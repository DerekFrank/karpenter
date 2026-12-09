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
	"fmt"
	"iter"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// sourceSlot is what one source contributes: its real record, from its entry in the source store, and a provisional
// one Reserve holds for it. The field counts the held record while there is one, and the real one otherwise.
type sourceSlot[K2 comparable, C any] struct {
	real    record[K2, C]
	hasReal bool
	held    *provisional[K2, C]
}

// provisional is a contribution Reserve holds for a source, until its real one covers it, Release ends it, it expires,
// the source object it's for goes, or the target entries it's held on go.
type provisional[K2 comparable, C any] struct {
	record record[K2, C]
	// expiry is the hold's deadline in the store's expiry heap, or nil for one that never expires, as once the
	// Derivation stopped.
	expiry *deadline
	// uid is the UID of the source object the hold is for, once bound: the source's at Reserve, or, for a source that
	// didn't exist yet, the first that appears. The hold ends once the source no longer holds an object of it. What Set
	// holds is bound at once, to the source as it is, so that for a source that doesn't exist it's the empty UID and its
	// absence: any object that appears ends it.
	uid   types.UID
	bound bool
	done  bool
}

// counted returns the record the slot counts, and whether it counts one.
func (s sourceSlot[K2, C]) counted() (record[K2, C], bool) {
	if s.held != nil {
		return s.held.record, true
	}
	return s.real, s.hasReal
}

// storeSlotLocked stores k's slot, or drops it once it has neither a real record nor a hold.
func (d *Derivation[K1, K2, O2, D2, C]) storeSlotLocked(k K1, s sourceSlot[K2, C]) {
	if !s.hasReal && s.held == nil {
		delete(d.slots, k)
		return
	}
	d.slots[k] = s
}

// realLocked returns source's real record, and whether it contributes one.
func (d *Derivation[K1, K2, O2, D2, C]) realLocked(source K1) (record[K2, C], bool) {
	s := d.slots[source]
	return s.real, s.hasReal
}

type onExpire struct{ fn func() }

func (onExpire) deriveOption() {}

// OnExpire is the option of a Derivation that calls fn for each of its holds that expires, under the target store's
// lock, such as to count holds whose caller never said what became of the object they were for. fn must not block.
func OnExpire(fn func()) DeriveOption { return onExpire{fn: fn} }

// Hold is a provisional contribution Reserve holds for a source, until the source's real contribution covers it,
// Release ends it, its TTL passes, the source object it's for goes, or the target entries it's held on go. Every hold
// that expires ends: once it's covered, a caller does nothing more with it.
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
// for a Derivation keyed by one, and a set for a Derivation keyed by a set.
//
// The hold holds until the first of: source's real contribution covers it (Contribution.Covers); Release; ttl on the store's clock,
// a ttl that isn't positive never expiring, nor any hold once the Derivation stops; the source object it's for going,
// or another UID replacing it, the object being the one source holds at Reserve, or, for a source that doesn't exist
// yet, the first that appears; and the target entry of a key going, which ends the hold on that key, and the hold once
// it holds no key.
//
// admit sees each key's entry with the hold counted in its Derived fields: source's current contribution there, and
// what replacing contribute there, taken out, and value put in. It must not change the entry. replacing are sources
// that stop contributing before source counts, such as the nodes a disruption replaces, each credited once. One
// refusal holds nothing, leaves a hold source had as it was, and returns the key that refused.
//
// A source whose real contribution already covers value is counted already, so Reserve holds nothing and succeeds,
// with an empty Hold. A Reserve for a source that holds already replaces its hold, all or none, as one move of the
// field: a decision that narrows or redoes what it holds. One that holds what the hold holds, to the same keys, only
// moves its expiry to ttl from now, and writes and notifies nothing. A removed Derivation grants nothing.
func (d *Derivation[K1, K2, O2, D2, C]) Reserve(source K1, keys []K2, value func(real C, exists bool) C, ttl time.Duration,
	replacing []K1, admit func(key K2, e Entry[O2, D2]) bool) (*Hold, K2, bool) {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	return d.reserveLocked(source, keys, value, expires, replacing, false, admit)
}

// Set holds value as source's contribution to every one of keys, all or none, under the target store's lock, as Reserve
// does, for a held-only field: one no source's real contribution ever covers, so that only what's Set sets it, such as
// a NodePool's drift back-off. It returns no Hold: what Set holds ends by Release(source), at ttl on the store's clock
// (never, for a ttl that isn't positive), with the source object or another UID replacing it, or with the target
// entry of a key, so a writer whose values replace each other needn't keep each one's Hold. It's bound to the source
// object Set sees, never a later one: what's Set for a source that doesn't exist ends once an object appears for it,
// so that a value written about an object never outlives the object, nor passes to one recreated under its key. admit
// sees each key's entry with value counted in place of what source held, and one refusal holds nothing, leaves what
// source held as it was, and returns the key that refused. A Set for a source that holds already replaces what it
// holds, and one that holds what it holds, to the same keys, only moves its expiry to ttl from now, writing and
// notifying nothing.
func (d *Derivation[K1, K2, O2, D2, C]) Set(source K1, keys []K2, value C, ttl time.Duration, admit func(key K2, e Entry[O2, D2]) bool) (K2, bool) {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	_, refused, ok := d.reserveLocked(source, keys, func(C, bool) C { return value }, expires, nil, true, admit)
	return refused, ok
}

// SetAt is Set of a value the caller computed from the field as it read it, at version, its Version in the entry it
// read: a read-modify-write of the field. If the field's version in the entry of any of keys has moved since, the
// write is rejected with a *Conflict, holding nothing and leaving what source held as it was. SetAt doesn't retry: the
// caller rereads the field and decides, whether to recompute its value and SetAt again, or to drop the write, as a
// write whose effect the other one already made would. Without a conflict, it's Set: one refusal returns the key that
// refused, and nil.
func (d *Derivation[K1, K2, O2, D2, C]) SetAt(version uint64, source K1, keys []K2, value C, ttl time.Duration,
	admit func(key K2, e Entry[O2, D2]) bool) (K2, bool, error) {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	var none K2
	for _, k := range keys {
		if current := store.entryLocked(k).versions.of(d.field.slot); current != version {
			return none, false, &Conflict{Read: version, Current: current}
		}
	}
	_, refused, ok := d.reserveLocked(source, keys, func(C, bool) C { return value }, expires, nil, true, admit)
	return refused, ok, nil
}

// Conflict is SetAt's rejection of a write whose field another write moved since the caller read it.
type Conflict struct {
	// Read is the version the caller read, and Current the field's version at the write.
	Read, Current uint64
}

func (c *Conflict) Error() string {
	return fmt.Sprintf("the field moved from version %d to %d since it was read", c.Read, c.Current)
}

// ReserveEach holds value for each of sources in turn, as Reserve does, under one hold of the target store's lock, until
// one is refused, and returns the holds of those before it, so sources may yield names as they're asked for, under the
// lock, cheaply and without blocking: a decision for several objects at once, such as a static
// NodePool's replicas, that no other admission interleaves with. admit sees the entries with the holds granted before
// each counted.
func (d *Derivation[K1, K2, O2, D2, C]) ReserveEach(sources iter.Seq[K1], keys []K2, value func(real C, exists bool) C, ttl time.Duration,
	replacing []K1, admit func(key K2, e Entry[O2, D2]) bool) []*Hold {
	store := d.to
	expires := d.expiresAt(ttl)
	store.lock()
	defer store.unlock()
	var holds []*Hold
	for source := range sources {
		hold, _, ok := d.reserveLocked(source, keys, value, expires, replacing, false, admit)
		if !ok {
			break
		}
		holds = append(holds, hold)
	}
	return holds
}

// expiresAt returns when a hold reserved now for ttl expires, or the zero time, never, for a ttl that isn't positive.
func (d *Derivation[K1, K2, O2, D2, C]) expiresAt(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return d.to.now().Add(ttl)
}

// reserveLocked holds value for source, as Reserve and Set do. A pinned hold is bound to the source object as it is now,
// or to its absence: it ends once another object, or any for a source that doesn't exist, takes the source's key. An
// unpinned one, for a source that doesn't exist yet, binds to the first object that appears.
func (d *Derivation[K1, K2, O2, D2, C]) reserveLocked(source K1, keys []K2, value func(real C, exists bool) C, expires time.Time,
	replacing []K1, pinned bool, admit func(key K2, e Entry[O2, D2]) bool) (*Hold, K2, bool) {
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
	next := d.recordOf(d.heldKeysLocked(source, keys), v)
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
		e := d.to.entryLocked(key)
		for _, c := range credited {
			if c.has(key) {
				d.remove(&e.Derived, c.value)
			}
		}
		if had && before.has(key) {
			d.update(&e.Derived, v, before.value)
		} else {
			var zero C
			d.update(&e.Derived, v, zero)
		}
		if !admit(key, e) {
			return nil, key, false
		}
	}
	held := &provisional[K2, C]{record: next}
	d.markMayHold(source)
	held.uid, held.bound = d.uidOf(d.current(source))
	held.bound = held.bound || pinned
	same := s.held != nil && d.sameRecord(s.held.record, next)
	if same {
		// The hold holds this already, for the object it's bound to: only its expiry moves.
		held.uid, held.bound = s.held.uid, s.held.bound
	}
	if s.held != nil {
		d.endLocked(&s)
	}
	held.expiry = d.deadlineLocked(source, held, expires)
	s.held = held
	if !same {
		d.moveLocked(before, had, next, true)
	}
	d.storeSlotLocked(source, s)
	return &Hold{release: func() { d.release(source, held) }}, none, true
}

// deadlineLocked schedules held to expire at expires, and returns its deadline, or nil for a hold that never expires:
// one whose expires is the zero time, or any once the Derivation stopped.
func (d *Derivation[K1, K2, O2, D2, C]) deadlineLocked(source K1, held *provisional[K2, C], expires time.Time) *deadline {
	if d.stopped || expires.IsZero() {
		return nil
	}
	return d.to.scheduleLocked(expires, func() { d.expireLocked(source, held) })
}

// sameRecord returns whether a and b hold one value to the same keys, so that holding b in place of a moves nothing.
func (d *Derivation[K1, K2, O2, D2, C]) sameRecord(a, b record[K2, C]) bool {
	if a.len() != b.len() || !d.equal(a.value, b.value) {
		return false
	}
	for i := range a.len() {
		if !b.has(a.at(i)) {
			return false
		}
	}
	return true
}

// targetGoneLocked ends the hold on key of each hold there, once key's object went from the target store, moving the
// field to what the source counts without it, and ends a hold left with no key.
func (d *Derivation[K1, K2, O2, D2, C]) targetGoneLocked(key K2) {
	for source, s := range d.slots {
		if s.held == nil || !s.held.record.has(key) {
			continue
		}
		before := s.held.record
		if before.len() > 1 {
			next := before
			next.keys = sliceKeys(slices.DeleteFunc(slices.Clone(before.keys.few), func(k K2) bool { return k == key }))
			s.held.record = next
			d.moveLocked(before, true, next, true)
			continue
		}
		d.endLocked(&s)
		d.clearMayHold(source)
		after, has := s.counted()
		d.moveLocked(before, true, after, has)
		d.storeSlotLocked(source, s)
	}
}

// recordOf returns a hold's record of v for keys: a set for a Derivation keyed by one, and the one key otherwise.
func (d *Derivation[K1, K2, O2, D2, C]) recordOf(keys []K2, v C) record[K2, C] {
	if d.set {
		return record[K2, C]{keys: sliceKeys(unique(keys)), set: true, value: v}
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
func (d *Derivation[K1, K2, O2, D2, C]) endLocked(s *sourceSlot[K2, C]) {
	s.held.done = true
	d.to.unscheduleLocked(s.held.expiry)
	s.held.expiry = nil
	s.held = nil
}

// Release ends the hold source holds, whichever Reserve made it, and moves the field back to source's real
// contribution, for a writer that ends a value it holds without keeping each Reserve's Hold: one whose holds replace
// each other, such as a NodePool's drift back-off, which each failure re-reserves at its next level. Release of a source
// that holds nothing does nothing.
func (d *Derivation[K1, K2, O2, D2, C]) Release(source K1) {
	d.to.lock()
	defer d.to.unlock()
	if held := d.slots[source].held; held != nil {
		d.releaseLocked(source, held)
	}
}

// release ends held, if it's still source's hold, and moves the field back to source's real contribution.
func (d *Derivation[K1, K2, O2, D2, C]) release(source K1, held *provisional[K2, C]) {
	d.to.lock()
	defer d.to.unlock()
	d.releaseLocked(source, held)
}

func (d *Derivation[K1, K2, O2, D2, C]) releaseLocked(source K1, held *provisional[K2, C]) {
	s := d.slots[source]
	if held.done || s.held != held {
		return
	}
	before, had := s.counted()
	d.endLocked(&s)
	d.clearMayHold(source)
	after, has := s.counted()
	d.moveLocked(before, had, after, has)
	d.storeSlotLocked(source, s)
}

// expireLocked ends a hold whose TTL passed, from the store's expiry heap.
func (d *Derivation[K1, K2, O2, D2, C]) expireLocked(source K1, held *provisional[K2, C]) {
	held.expiry = nil
	if held.done {
		return
	}
	if d.onExpire != nil {
		d.onExpire()
	}
	d.releaseLocked(source, held)
}

// markMayHold records that source may hold, under to's lock, before the hold reads the source's slot.
func (d *Derivation[K1, K2, O2, D2, C]) markMayHold(source K1) {
	if _, ok := d.mayHold.Load(source); ok {
		return
	}
	d.mayHolds.Add(1)
	d.mayHold.Store(source, struct{}{})
}

// clearMayHold drops source from those that may hold, under to's lock.
func (d *Derivation[K1, K2, O2, D2, C]) clearMayHold(source K1) {
	if d.mayHolds.Load() == 0 {
		return
	}
	if _, ok := d.mayHold.LoadAndDelete(source); ok {
		d.mayHolds.Add(-1)
	}
}

// mayHoldFor returns whether source may hold, without to's lock.
func (d *Derivation[K1, K2, O2, D2, C]) mayHoldFor(source K1) bool {
	if d.mayHolds.Load() == 0 {
		return false
	}
	_, ok := d.mayHold.Load(source)
	return ok
}

// HeldField builds a held-only field of store's entries: a DeriveFrom of the store onto itself that no entry
// contributes to, so that only what's Set for an entry, under its own key, sets it. It's how a record about an object,
// such as a NodePool's drift back-off or what the pod metrics have seen of a pod, lives on the object's entry rather
// than in a store of its own: what's Set is bound to the object Set sees, so it goes with the entry, or once another
// UID replaces it, and nothing has to drop it. The field wakes only as an entry's object appears, goes, or is replaced
// under another UID, so a change of the object, or of the entry's other Derived fields, recomputes nothing.
func HeldField[K comparable, O, D, V any](store *Store[K, O, D], field func(*D) *V) *Derivation[K, K, O, D, Value[V]] {
	return DeriveFrom(TileOf(store.Reader, identityOf[K, O, D]), store, func(K, identity) K {
		var none K
		return none
	}, func(K, identity) Value[V] { return Value[V]{} }, field)
}

// identity is the tile of an entry that is its object's UID, the empty UID for an object that isn't an API object.
type identity struct{ uid types.UID }

// Equal reports whether the UIDs are the same.
func (i identity) Equal(o identity) bool { return i == o }

func identityOf[K comparable, O, D any](_ K, e Entry[O, D]) identity {
	if o, ok := any(e.Object).(metav1.Object); ok {
		return identity{uid: o.GetUID()}
	}
	return identity{}
}
