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
	"iter"
	"slices"
	"time"
)

// Covering is an optional method of a Contribution: whether the receiver, a source's real contribution, counts what a
// provisional contribution held for the source counted, such as a NodeClaim's launched capacity for the largest
// capacity it could launch with. A Contribution without it is covered by nothing: its holds end only by Release or
// expiry.
type Covering[C any] interface {
	Covers(provisional C) bool
}

// coversOf returns C's Covers, or a func that returns false for a C without it.
func coversOf[C any]() func(real, held C) bool {
	var zero C
	if _, ok := any(zero).(Covering[C]); !ok {
		return func(C, C) bool { return false }
	}
	return func(real, held C) bool { return any(real).(Covering[C]).Covers(held) }
}

// sourceSlot is what one source contributes: its real record, from its entry in the source store, and a provisional
// one Reserve holds for it. The field counts the held record while there is one, and the real one otherwise.
type sourceSlot[K2 comparable, C any] struct {
	real    record[K2, C]
	hasReal bool
	held    *provisional[K2, C]
}

// provisional is a contribution Reserve holds for a source, until its real one covers it, Release ends it, or it expires.
type provisional[K2 comparable, C any] struct {
	record record[K2, C]
	// expiry is the hold's deadline in the store's expiry heap, or nil for one that never expires, as once the
	// Derivation stopped.
	expiry *deadline
	done   bool
}

// counted returns the record the slot counts, and whether it counts one.
func (s sourceSlot[K2, C]) counted() (record[K2, C], bool) {
	if s.held != nil {
		return s.held.record, true
	}
	return s.real, s.hasReal
}

// storeSlotLocked stores k's slot, or drops it once it has neither a real record nor a hold.
func (d *Derivation[K1, K2, D2, C]) storeSlotLocked(k K1, s sourceSlot[K2, C]) {
	if !s.hasReal && s.held == nil {
		delete(d.slots, k)
		return
	}
	d.slots[k] = s
}

// realLocked returns source's real record, and whether it contributes one.
func (d *Derivation[K1, K2, D2, C]) realLocked(source K1) (record[K2, C], bool) {
	s := d.slots[source]
	return s.real, s.hasReal
}

type onExpire struct{ fn func() }

func (onExpire) deriveOption() {}

// OnExpire is the option of a Derive that calls fn for each of its holds that expires, under the target store's lock,
// such as to count holds whose caller never said what became of the object they were for. fn must not block.
func OnExpire(fn func()) DeriveOption { return onExpire{fn: fn} }

// Hold is a provisional contribution Reserve holds for a source, until the source's real contribution covers it,
// Release ends it, or its TTL passes. Every hold ends: once it's covered, a caller does nothing more with it.
type Hold struct {
	release func()
}

// Release ends the hold, for a write that definitely failed; an ambiguous failure leaves it to its TTL. Release of a
// hold that ended, of the empty Hold Reserve returns for a source that is counted already, or of a nil Hold, does
// nothing.
func (h *Hold) Release() {
	if h != nil && h.release != nil {
		h.release()
	}
}

// Reserve holds value as source's contribution to every one of keys, all or none, under the target store's lock, for a
// decision whose object will record it: such as the name of a NodeClaim about to be created, or of one about to be
// patched. value is computed from source's real contribution, if it has one, so that a provisional contribution over
// an object that already counts, such as a reboot's, carries everything else the object contributes. keys are one key
// for a Derive keyed by one, and a set for a Derive keyed by a set. The hold holds until source's real contribution
// covers it (Covering), Release, or ttl on the store's clock, whichever is first; a ttl that isn't positive never
// expires, nor does any hold once the Derivation stops: it holds until it's covered or released.
//
// admit sees each key's fields as they would be with the hold counted: source's current contribution there, and what
// replacing contribute there, taken out, and value put in. replacing are sources that stop contributing before source
// counts, such as the nodes a disruption replaces, each credited once. One refusal holds nothing, and returns the key
// that refused.
//
// A source whose real contribution already covers value is counted already, so Reserve holds nothing and succeeds,
// with an empty Hold. A Reserve for a source that holds already replaces its hold, all or none, as one move of the
// field: a decision that narrows or redoes what it holds. A removed Derivation grants nothing.
func (d *Derivation[K1, K2, D2, C]) Reserve(source K1, keys []K2, value func(real C, exists bool) C, ttl time.Duration,
	replacing []K1, admit func(key K2, fields D2) bool) (*Hold, K2, bool) {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	return d.reserveLocked(source, keys, value, expires, replacing, admit)
}

// ReserveEach holds value for each of sources in turn, as Reserve does, under one hold of the target store's lock, until
// one is refused, and returns the holds of those before it, so sources may yield names as they're asked for, under the
// lock, cheaply and without blocking: a decision for several objects at once, such as a static
// NodePool's replicas, that no other admission interleaves with. admit sees the fields with the holds granted before
// each counted.
func (d *Derivation[K1, K2, D2, C]) ReserveEach(sources iter.Seq[K1], keys []K2, value func(real C, exists bool) C, ttl time.Duration,
	replacing []K1, admit func(key K2, fields D2) bool) []*Hold {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	var holds []*Hold
	for source := range sources {
		hold, _, ok := d.reserveLocked(source, keys, value, expires, replacing, admit)
		if !ok {
			break
		}
		holds = append(holds, hold)
	}
	return holds
}

// expiresAt returns when a hold reserved now for ttl expires, or the zero time, never, for a ttl that isn't positive.
func (d *Derivation[K1, K2, D2, C]) expiresAt(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return d.to.now().Add(ttl)
}

func (d *Derivation[K1, K2, D2, C]) reserveLocked(source K1, keys []K2, value func(real C, exists bool) C, expires time.Time,
	replacing []K1, admit func(key K2, fields D2) bool) (*Hold, K2, bool) {
	var none K2
	if d.removed {
		return nil, none, false
	}
	s := d.slots[source]
	v := value(s.real.value, s.hasReal)
	before, had := s.counted()
	if s.hasReal && d.covers(s.real.value, v) {
		// Counted already. A hold the source had is replaced with nothing: the field moves back to its real record.
		if s.held != nil {
			d.endLocked(&s)
			d.moveLocked(before, had, s.real, true)
			d.storeSlotLocked(source, s)
		}
		return &Hold{}, none, true
	}
	next := d.recordOf(keys, v)
	credited := make([]record[K2, C], 0, len(replacing))
	for i, r := range replacing {
		if r == source || slices.Contains(replacing[:i], r) {
			continue
		}
		if c, ok := d.slots[r].counted(); ok {
			credited = append(credited, c)
		}
	}
	for i := range next.len() {
		key := next.at(i)
		fields := d.to.derivedOfLocked(key)
		for _, c := range credited {
			if c.has(key) {
				d.remove(&fields, c.value)
			}
		}
		if had && before.has(key) {
			d.update(&fields, v, before.value)
		} else {
			var zero C
			d.update(&fields, v, zero)
		}
		if !admit(key, fields) {
			return nil, key, false
		}
	}
	if s.held != nil {
		d.endLocked(&s)
	}
	held := &provisional[K2, C]{record: next}
	if !d.stopped && !expires.IsZero() {
		held.expiry = d.to.scheduleLocked(expires, func() { d.expireLocked(source, held) })
	}
	s.held = held
	d.moveLocked(before, had, next, true)
	d.storeSlotLocked(source, s)
	return &Hold{release: func() { d.release(source, held) }}, none, true
}

// recordOf returns a hold's record of v for keys: a set for a Derive keyed by one, and the one key otherwise.
func (d *Derivation[K1, K2, D2, C]) recordOf(keys []K2, v C) record[K2, C] {
	if d.set {
		return record[K2, C]{keys: unique(keys), set: true, value: v}
	}
	switch len(keys) {
	case 0:
		return record[K2, C]{value: v}
	case 1:
		return record[K2, C]{key: keys[0], value: v}
	default:
		panic("Reserve of several keys against a Derive keyed by one")
	}
}

// endLocked drops s's hold, for its real contribution covering it, a Release, its TTL, or a Remove.
func (d *Derivation[K1, K2, D2, C]) endLocked(s *sourceSlot[K2, C]) {
	s.held.done = true
	d.to.unscheduleLocked(s.held.expiry)
	s.held.expiry = nil
	s.held = nil
}

// release ends held, if it's still source's hold, and moves the field back to source's real contribution.
func (d *Derivation[K1, K2, D2, C]) release(source K1, held *provisional[K2, C]) {
	d.to.lock()
	defer d.to.unlock()
	d.releaseLocked(source, held)
}

func (d *Derivation[K1, K2, D2, C]) releaseLocked(source K1, held *provisional[K2, C]) {
	s := d.slots[source]
	if held.done || s.held != held {
		return
	}
	before, had := s.counted()
	d.endLocked(&s)
	after, has := s.counted()
	d.moveLocked(before, had, after, has)
	d.storeSlotLocked(source, s)
}

// expireLocked ends a hold whose TTL passed, from the store's expiry heap.
func (d *Derivation[K1, K2, D2, C]) expireLocked(source K1, held *provisional[K2, C]) {
	held.expiry = nil
	if held.done {
		return
	}
	if d.onExpire != nil {
		d.onExpire()
	}
	d.releaseLocked(source, held)
}
