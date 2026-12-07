/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package state

import (
	"slices"
	"time"
)

// An Earmark holds values in the Derived fields of the entries a Derivation feeds, for objects a caller is about to create,
// so that a decision against a limit counts what is already on its way. A Claim is held from Reserve until the
// Derivation counts the source it was bound to at the claim's own key, until that source stops contributing or goes
// away, until it is released, or until it expires, whichever is first. Reserve, the handoff to the Derivation and
// Release all run under the store's one lock, so the entry's fields never count a claimed object zero times: at most
// twice, while a claim is bound to an object already counted.
//
// The TTL bounds what a caller that never says what became of its object holds: one that dropped its work without
// releasing, whose create failed ambiguously, or whose object went before the Derivation saw it. A claim bound to a
// source the Derivation sees contributing to its key doesn't expire, however long the source takes to count it, because
// the source ends it: the Derivation counts it, or sees it stop contributing or go. Expiry is an event: a claim expires
// when its TTL passes on the store's clock, through the store's expiry heap, and notifies the key.
//
// A held value H is a Contribution to the field of the Derived fields that NewEarmark names: Update from the zero H
// holds it, and the zero H's Update in place of it releases it. counts returns whether a source's contribution counts
// what a claim held for it, such as a NodeClaim's launched capacity for a claim of its largest instance type.
type Earmark[K1, K comparable, O, D, I, C, H any] struct {
	derivation *Derivation[K1, K, O, D, I, C]
	// hold writes h to the field, and unhold takes it out.
	hold   func(fields *D, h H)
	unhold func(fields *D, h H)
	counts func(C) bool
	ttl    time.Duration
	// onExpire, if set, is called under the store's lock for each claim that expires.
	onExpire func(key K, held H)

	live map[*Claim[K1, K, H]]struct{}
	// bound are the claims bound to each source, at most one per key.
	bound map[K1][]*Claim[K1, K, H]
	// stopped is whether the Derivation stopped, after which the claims never expire. It's guarded by the store's lock.
	stopped bool
}

// Claim holds a value against a key until the source it is for is counted. Every Claim ends exactly once: Bind it to
// its source once created, Release it if the source won't be, or let it expire.
type Claim[K1, K comparable, H any] struct {
	bind    func(*Claim[K1, K, H], K1)
	release func(*Claim[K1, K, H])
	key     K
	held    H
	// expiry is the claim's deadline in the store's expiry heap, or nil once it's bound to a source the Derivation
	// sees contributing, or the Derivation stopped.
	expiry *deadline
	source K1
	// seen is whether the Derivation has seen the claim's source contributing to the claim's key.
	seen bool
	done bool
}

// NewEarmark returns an Earmark against the keys derivation feeds, which holds its values in the field that field points
// to in the Derived fields, as a Derive's field does, such as func(f *NodePoolFields) *int { return &f.Reserved }. A
// claim whose source the Derivation hasn't seen contributing within ttl of its Reserve expires at its TTL, on the
// clock of the Derivation's target, and onExpire, if it isn't nil, is called with it under the store's lock, such as
// to count claims whose caller never bound or released them; onExpire must not block. Once the Derivation stops or is
// removed, no claim expires.
func NewEarmark[H Contribution[F, H], K1, K comparable, O, D, I, F, C any](derivation *Derivation[K1, K, O, D, I, C], field func(*D) *F,
	counts func(C) bool, ttl time.Duration, onExpire func(key K, held H)) *Earmark[K1, K, O, D, I, C, H] {
	c := &Earmark[K1, K, O, D, I, C, H]{
		derivation: derivation,
		hold: func(fields *D, h H) {
			var zero H
			f := field(fields)
			*f = h.Update(*f, zero)
		},
		unhold: func(fields *D, h H) {
			var zero H
			f := field(fields)
			*f = zero.Update(*f, h)
		},
		counts:   counts,
		ttl:      ttl,
		onExpire: onExpire,
		live:     map[*Claim[K1, K, H]]struct{}{},
		bound:    map[K1][]*Claim[K1, K, H]{},
	}
	to := derivation.to
	to.lock()
	derivation.settles = append(derivation.settles, c.settleLocked)
	derivation.removes = append(derivation.removes, c.releaseAllLocked)
	derivation.stops = append(derivation.stops, c.stopLocked)
	to.unlock()
	return c
}

// Reserve holds up to n claims of value against key, one at a time while admit accepts key's Derived fields with the
// claim held, and returns them. admit sees the fields as every write before it left them, including other claims, and
// checks every condition the decision depends on. n is the most the caller wants, never a shortfall computed from a
// read taken outside Reserve.
//
// replacing are the sources the new objects replace, which stop contributing before the new objects count, such as
// the nodes a disruption replaces, or nil: admit sees key's fields without what replacing contribute to key, as the
// Derivation counts them under the same lock, so a replaced source that already stopped contributing isn't credited
// twice.
func (c *Earmark[K1, K, O, D, I, C, H]) Reserve(key K, n int, value H, replacing []K1, admit func(D) bool) []*Claim[K1, K, H] {
	store := c.derivation.to
	expires := store.now().Add(c.ttl)
	store.lock()
	defer store.unlock()
	if c.derivation.removed {
		return nil
	}
	var claims []*Claim[K1, K, H]
	f := store.derivedOfLocked(key)
	view := f
	seen := make(map[K1]struct{}, len(replacing))
	for _, source := range replacing {
		if _, ok := seen[source]; ok {
			continue
		}
		seen[source] = struct{}{}
		if r, ok := c.derivation.realLocked(source); ok && r.has(key) {
			c.derivation.remove(&view, r.value)
		}
	}
	for range n {
		next := view
		c.hold(&next, value)
		if !admit(next) {
			break
		}
		view = next
		c.hold(&f, value)
		claim := &Claim[K1, K, H]{bind: c.bind, release: c.release, key: key, held: value}
		if !c.stopped {
			claim.expiry = store.scheduleLocked(expires, func() { c.expireLocked(claim) })
		}
		c.live[claim] = struct{}{}
		claims = append(claims, claim)
	}
	if len(claims) == 0 {
		return nil
	}
	store.derivedLocked(key, func(d *D) { *d = f }, len(claims))
	return claims
}

// Bind ties the claim to the source it was reserved for, once created. The claim is released when the Derivation
// counts that source at the claim's key, at once if it already has, or when the source stops contributing or goes away
// first, or stops contributing to the claim's key after the Derivation saw it there. Once the Derivation sees the
// source contributing to the claim's key, the claim doesn't expire.
func (cl *Claim[K1, K, H]) Bind(source K1) { cl.bind(cl, source) }

// Release releases the claim, for a source the caller won't create. It does nothing to a claim that has ended.
func (cl *Claim[K1, K, H]) Release() { cl.release(cl) }

func (c *Earmark[K1, K, O, D, I, C, H]) bind(claim *Claim[K1, K, H], source K1) {
	store := c.derivation.to
	store.lock()
	defer store.unlock()
	if claim.done {
		return
	}
	r, seen := c.derivation.realLocked(source)
	seen = seen && r.has(claim.key)
	if seen && c.counts(r.value) {
		c.releaseLocked(claim)
		return
	}
	for _, other := range c.bound[source] {
		if other != claim && other.key == claim.key {
			c.releaseLocked(other)
		}
	}
	c.unbindLocked(claim)
	claim.source = source
	c.bound[source] = append(c.bound[source], claim)
	if seen {
		claim.seen = true
		c.keepLocked(claim)
	}
}

func (c *Earmark[K1, K, O, D, I, C, H]) release(claim *Claim[K1, K, H]) {
	store := c.derivation.to
	store.lock()
	defer store.unlock()
	c.releaseLocked(claim)
}

// settleLocked releases each claim bound to source once the Derivation counts it at the claim's key, one of the keys it
// contributes to, or once it stops contributing or is gone. A claim whose source contributes to its key without
// counting it doesn't expire. A source contributing to other keys alone leaves a claim it was never seen contributing
// to the key of as it was, since it counts nothing the claim holds, and releases one it left the key of, which it no
// longer counts toward.
func (c *Earmark[K1, K, O, D, I, C, H]) settleLocked(source K1, next record[K, C], contributes bool) {
	claims := c.bound[source]
	if len(claims) == 0 {
		return
	}
	for _, claim := range slices.Clone(claims) {
		switch {
		case contributes && !next.has(claim.key) && !claim.seen:
		case contributes && next.has(claim.key) && !c.counts(next.value):
			claim.seen = true
			c.keepLocked(claim)
		default:
			c.releaseLocked(claim)
		}
	}
}

// unbindLocked drops the claim from the claims bound to its source, if it's among them.
func (c *Earmark[K1, K, O, D, I, C, H]) unbindLocked(claim *Claim[K1, K, H]) {
	bound := c.bound[claim.source]
	i := slices.Index(bound, claim)
	if i < 0 {
		return
	}
	if len(bound) == 1 {
		delete(c.bound, claim.source)
		return
	}
	c.bound[claim.source] = slices.Delete(slices.Clone(bound), i, i+1)
}

// keepLocked makes the claim never expire.
func (c *Earmark[K1, K, O, D, I, C, H]) keepLocked(claim *Claim[K1, K, H]) {
	c.derivation.to.unscheduleLocked(claim.expiry)
	claim.expiry = nil
}

func (c *Earmark[K1, K, O, D, I, C, H]) releaseLocked(claim *Claim[K1, K, H]) {
	if claim.done {
		return
	}
	claim.done = true
	delete(c.live, claim)
	c.unbindLocked(claim)
	c.keepLocked(claim)
	c.derivation.to.derivedLocked(claim.key, func(f *D) { c.unhold(f, claim.held) }, -1)
}

// expireLocked ends a claim whose TTL passed, from the store's expiry heap.
func (c *Earmark[K1, K, O, D, I, C, H]) expireLocked(claim *Claim[K1, K, H]) {
	claim.expiry = nil
	if claim.done {
		return
	}
	if c.onExpire != nil {
		c.onExpire(claim.key, claim.held)
	}
	c.releaseLocked(claim)
}

// releaseAllLocked releases every claim, for a Derivation that's being removed.
func (c *Earmark[K1, K, O, D, I, C, H]) releaseAllLocked() {
	for claim := range c.live {
		c.releaseLocked(claim)
	}
}

// stopLocked makes every claim never expire, for a Derivation that stopped following its source.
func (c *Earmark[K1, K, O, D, I, C, H]) stopLocked() {
	c.stopped = true
	for claim := range c.live {
		c.keepLocked(claim)
	}
}
