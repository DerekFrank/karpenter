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
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// Contribution is what one entry of a store contributes to one field of the Derived fields of an entry of another: the
// field its Derive names. F is that field's type, never the whole Derived struct.
// Derive dispatches each change to Update, and removes a contribution with the zero C as the receiver:
//   - new to a key: next.Update(field, zero);
//   - same key, contribution changed: next.Update(field, prev);
//   - same key, contribution equal: nothing;
//   - key changed: zero.Update(field, prev) at the old key, then next.Update(field, zero) at the new key;
//   - key became zero, or the source entry gone: zero.Update(field, prev) at the old key.
//
// The zero C contributes nothing: zero.Update(field, zero) is field, zero.Update(c.Update(field, zero), c) is field
// again, and next.Update(field, prev) equals next.Update(zero.Update(field, prev), zero). So Update is correct on a zero
// receiver: what it needs to take prev's part out, such as the key of the pod prev holds, it reads from prev, never from
// the receiver or the Derive's source key. Update returns a new field and leaves the one it gets intact. Count, Sum and
// Value are shared contributions, as is resources.Resources outside this package; a contribution of its own writes each
// of its fields through one of them where one fits.
type Contribution[F, C any] interface {
	// Update returns field with the receiver contributing to it in place of prev, the zero C if the source is new to
	// the key. The zero receiver takes prev out.
	Update(field F, prev C) F
	// Equal reports whether Update would leave the field the same holding the receiver or the other: only then is a
	// recompute's contribution compared away. A false equal loses an update; a false unequal costs a write.
	Equal(C) bool
	// Covers reports whether the receiver, a source's real contribution, counts what a provisional one Reserve holds for
	// the source counted, such as a NodeClaim's launched capacity for the largest capacity it could launch with, so that
	// the commit that counts it ends the hold. The shared contributions cover once the real one contributes something,
	// so a field of a Derive whose real records are always zero, which only its holds move, is never covered.
	Covers(provisional C) bool
}

// Derivation keeps the Derived fields of a store's entries up to date from the entries of another store. Make one with
// Derive.
type Derivation[K1, K2 comparable, O2, D2, I2, C any] struct {
	// update writes next in place of prev to the field the Derive names.
	update func(fields *D2, next, prev C)
	// equal is the contribution's Equal: whether next would leave the field as prev did.
	equal func(prev, next C) bool
	// applyFrom applies a source key's latest entry: it recomputes the contribution only once the entry's tile changes.
	applyFrom func(K1)
	// recompute reads a source key's latest entry and computes its contribution, and returns the commit of it, which
	// returns false, committing nothing, if the source's slot changed since: apply's two halves, which an apply runs
	// back to back.
	recompute func(K1) func() bool
	current   func(K1) any
	// uidOf returns the UID of the source object a slot read holds, the empty UID for a source that isn't an API
	// object, and whether the source exists.
	uidOf      func(slot any) (types.UID, bool)
	fromSynced func() bool
	to         *core[K2, O2, D2, I2]

	// slots are what each source key contributes, under to's lock: its real record, and what Reserve holds for it.
	slots map[K1]sourceSlot[K2, C]
	// set is whether the Derive is keyed by a set, as a hold's record is then.
	set bool
	// selected is the state of a Derive keyed by GenericSelectors, nil for one keyed by keys.
	selected *selections[K1, K2]
	// covers is C's Covers.
	covers func(real, held C) bool
	// onExpire, if set, is called under to's lock for each hold that expires.
	onExpire func()
	// stopped is whether the Derivation stopped, after which no hold expires, under to's lock.
	stopped bool
	// removed is whether Remove took back what the Derivation contributed, under to's lock.
	removed bool
	// mayHold are the sources Reserve held for, stored under to's lock before the hold binds to the source's slot, so that
	// a DeriveFrom that reads it without the lock skips no change of a source that holds. A hold that ends drops its source,
	// as a Remove or a refused Reserve may not, until a DeriveFrom's commit finds it without one. mayHolds counts them,
	// added to before a source is stored, so that a DeriveFrom that reads none skips the map: the common case, no holds.
	mayHold  sync.Map // K1 -> struct{}
	mayHolds atomic.Int64

	swept       atomic.Bool
	unsubscribe func()
}

// record is what a source contributes: value, to key for a Derive keyed by one, or to each of keys for a Derive keyed by
// a set.
//
// A set record's keys are a slice (sliceKeys), which a selector's touch may move a key of in place, or, for a Containing
// selector, the keys its index holds under its value, a keySet the record shares with the index rather than copies.
type record[K comparable, C any] struct {
	key   K
	keys  keySet[K] // bounded: the keys one source contributes to
	set   bool
	value C
}

// sliceKeys is a set record's keys: keys, each once, as a slice of any length.
func sliceKeys[K comparable](keys []K) keySet[K] { return keySet[K]{few: keys} }

// len returns how many keys the record contributes to.
func (r record[K, C]) len() int {
	if r.set {
		return r.keys.len()
	}
	var zero K
	if r.key == zero {
		return 0
	}
	return 1
}

// at returns the i-th key the record contributes to, of a record whose keys are a slice: one of a selector other than
// Containing, a hold's, or one of linearMax keys or fewer, which a persistent Map never is.
func (r record[K, C]) at(i int) K {
	if r.set {
		return r.keys.few[i]
	}
	return r.key
}

// slice returns the keys the record contributes to: a set record's own slice, or a persistent Map's keys copied to
// one. A record's loops range a slice rather than an iterator, whose closures would move each record to the heap.
func (r record[K, C]) slice() []K {
	if r.set {
		return r.keys.slice()
	}
	var zero K
	if r.key == zero {
		return nil
	}
	return []K{r.key}
}

// has returns whether the record contributes to k.
func (r record[K, C]) has(k K) bool {
	if r.set {
		return r.keys.has(k)
	}
	var zero K
	return k != zero && r.key == k
}

func (c *core[K, O, D, I]) lock() { c.mu.Lock() }

func (c *core[K, O, D, I]) now() time.Time { return c.clock.Now() }

func (c *core[K, O, D, I]) derivedOfLocked(key K) D {
	sl, _ := c.load(key)
	return sl.entry.Derived
}

// entryLocked returns key's entry as the store holds it, without copying it.
func (c *core[K, O, D, I]) entryLocked(key K) Entry[O, D, I] {
	sl, _ := c.load(key)
	return sl.entry
}

// addSourceLocked records what feeds the store: synced, which the store's Synced waits on, stop, which Close calls,
// and gone, if it isn't nil, which is called under the lock with each key whose object goes.
func (c *core[K, O, D, I]) addSourceLocked(id any, synced func() bool, stop func(), gone func(K)) {
	c.sources[id] = synced
	c.stops[id] = stop
	if gone != nil {
		c.gones[id] = gone
	}
}

func (c *core[K, O, D, I]) removeSourceLocked(id any) {
	delete(c.sources, id)
	delete(c.stops, id)
	delete(c.gones, id)
}

// goneLocked tells each source of the store that key's object went: an object store's object removed or replaced
// under another UID, or the object a feed reports for a store from NewStore removed. It's called once the slot without
// the object is stored, so what a source writes to key's Derived lands on it.
func (c *core[K, O, D, I]) goneLocked(key K) {
	for _, gone := range c.gones {
		gone(key)
	}
}

// DeriveOption configures a Derive or a DeriveFrom: FromObject and OnExpire.
type DeriveOption interface{ deriveOption() }

type fromObject struct{}

func (fromObject) deriveOption() {}

// FromObject is the option of a Derive whose key and value read only the source entry's object, such as a Node's
// NodePool label: it recomputes an entry's contribution only when its object changes, so a change of the entry's
// Derived or Intent, such as a pod binding to a Node, costs a comparison. The source's object type is comparable, as a
// pointer to an API object is, or the Derive panics. A DeriveFrom reads the object through ObjectTile instead.
func FromObject() DeriveOption { return fromObject{} }

// Keys is a Derive's key: the one key in to that a source entry contributes to, the zero key for none, the set of
// keys it contributes to, each once, empty for none, or a GenericSelector of them, nil for none.
type Keys[K1 comparable, O1, D1, I1 any, K2 comparable] interface {
	func(K1, Entry[O1, D1, I1]) K2 | func(K1, Entry[O1, D1, I1]) []K2 | func(K1, Entry[O1, D1, I1]) GenericSelector[K2]
}

// Derive keeps one field of the Derived fields of to's entries up to date from from's entries, such as each NodeClaim's
// capacity summed onto its NodePool's Usage. Each entry of from contributes value(key, entry) to the field that field
// points to in the Derived fields under each key that key returns in to, dispatched to the contribution's Update as
// Contribution describes. field returns the address of one field of the fields it's given, as NewIntent's does, such
// as func(f *NodePoolFields) *int { return &f.Drifted }, never the fields themselves: a Derived that is the field alone
// is a one-field struct. A join is a Derive onto an entry, such as a Node onto its NodeClaim's entry.
//
// key returns one key, a zero key meaning an entry contributes to nothing, a set of keys, a single key being a set of
// one and the zero key the empty set, a key it returns twice counting once, or a GenericSelector, which the commit
// resolves under to's lock. On each recompute of an entry keyed by a set, a key in both its old and new sets takes
// next.Update(field, prev), one only in the old takes zero.Update(field, prev), and one only in the new takes
// next.Update(field, zero), all committed once under to's lock.
//
// key, value and field are pure: key and value read only the source entry, never block and do no I/O. A value that
// depends on another store's entries reads them from the source's own entry, where a Derive from that store carries
// them, as a pod's Volumes carry its PVCs' drivers; a key that depends on them is a GenericSelector, which a write of
// the target re-resolves. FromObject is the option of a Derive that reads only the source's object.
//
// Derive is DeriveFrom of the tile of from's entries that is the whole entry, which a change of the entry always moves,
// or, with FromObject, only one of its object: Derive applies from's entries before it returns, and each change of from
// after from's lock is released, so to can briefly lag from. to is synced once from is.
func Derive[K1, K2 comparable, O1, D1, I1, O2, D2, I2, F any, C Contribution[F, C], KS Keys[K1, O1, D1, I1, K2]](from Reader[K1, O1, D1, I1], to *Store[K2, O2, D2, I2],
	key KS, value func(K1, Entry[O1, D1, I1]) C, field func(*D2) *F, opts ...DeriveOption) *Derivation[K1, K2, O2, D2, I2, C] {
	cfg := deriveConfigOf[O1](opts)
	if cfg.fromObject && !reflect.TypeFor[O1]().Comparable() {
		panic(fmt.Sprintf("FromObject of a store of %s, which isn't comparable", reflect.TypeFor[O1]()))
	}
	byObject := cfg.fromObject
	tile := TileOf(from, func(_ K1, e Entry[O1, D1, I1]) entryTile[O1, D1, I1] {
		return entryTile[O1, D1, I1]{entry: e, byObject: byObject}
	})
	keyOf, selOf, set := recordKeys[K1, Entry[O1, D1, I1], K2, C](any(key))
	var tileKey func(K1, entryTile[O1, D1, I1]) record[K2, C]
	var tileSel func(K1, entryTile[O1, D1, I1]) GenericSelector[K2]
	if keyOf != nil {
		tileKey = func(k K1, t entryTile[O1, D1, I1]) record[K2, C] { return keyOf(k, t.entry) }
	}
	if selOf != nil {
		tileSel = func(k K1, t entryTile[O1, D1, I1]) GenericSelector[K2] { return selOf(k, t.entry) }
	}
	how := never
	if byObject {
		how = onChange
	}
	return derive(tile, how, to, tileKey, tileSel, set, func(k K1, t entryTile[O1, D1, I1]) C { return value(k, t.entry) }, field, cfg)
}

// entryTile is a Derive's tile of a source entry: the entry itself. Two compare equal only for a Derive FromObject,
// and only when they hold the same object, so a plain Derive recomputes on every change of the entry.
type entryTile[O, D, I any] struct {
	entry    Entry[O, D, I]
	byObject bool
}

// Equal returns whether the entries hold the same object, for a Derive FromObject, and false otherwise.
func (e entryTile[O, D, I]) Equal(o entryTile[O, D, I]) bool {
	return e.byObject && any(e.entry.Object) == any(o.entry.Object)
}

// deriveConfig is a Derive's or a DeriveFrom's options.
type deriveConfig struct {
	fromObject bool
	expired    func()
}

func deriveConfigOf[O1 any](opts []DeriveOption) deriveConfig {
	var cfg deriveConfig
	for _, opt := range opts {
		switch o := opt.(type) {
		case onExpire:
			cfg.expired = o.fn
		case fromObject:
			cfg.fromObject = true
		default:
			panic(fmt.Sprintf("%T doesn't configure a Derive from a store of %s", opt, reflect.TypeFor[O1]()))
		}
	}
	return cfg
}

// recordKeys returns the func that computes a source's record, without its value, from a Derive's key, of the source
// entry, or a DeriveFrom's, of its source tile, and whether the record is keyed by a set.
//
// A key that returns a GenericSelector returns no record func, and the func that returns the selector, whose keys the
// commit resolves under the target's lock.
func recordKeys[K1 comparable, A any, K2 comparable, C any](key any) (func(K1, A) record[K2, C], func(K1, A) GenericSelector[K2], bool) {
	switch k := key.(type) {
	case func(K1, A) K2:
		return func(source K1, a A) record[K2, C] { return record[K2, C]{key: k(source, a)} }, nil, false
	case func(K1, A) []K2:
		return func(source K1, a A) record[K2, C] {
			return record[K2, C]{keys: sliceKeys(unique(k(source, a))), set: true}
		}, nil, true
	case func(K1, A) GenericSelector[K2]:
		return nil, k, true
	default:
		panic(fmt.Sprintf("%T isn't the key of a Derive", key))
	}
}

// recordOf returns the record of source k of a, without its value, from recordKeys' funcs: keyOf's record, or, for a
// Derive keyed by selectors, a set record whose keys the commit resolves and selOf's selector. It returns whether the
// source contributes: a record of keys, or a selector that isn't nil.
func recordOf[K1, K2 comparable, A, C any](k K1, a A, keyOf func(K1, A) record[K2, C], selOf func(K1, A) GenericSelector[K2]) (record[K2, C], GenericSelector[K2], bool) {
	if selOf != nil {
		sel := selOf(k, a)
		return record[K2, C]{set: true}, sel, sel != nil
	}
	next := keyOf(k, a)
	return next, nil, next.len() != 0
}

// addToTargetLocked registers d as a source of its target, and, keyed by selectors, as a listener of the Terms each
// target write touches.
func (d *Derivation[K1, K2, O2, D2, I2, C]) addToTargetLocked() {
	d.to.addSourceLocked(d, d.synced, d.stop, d.targetGoneLocked)
	if d.selected != nil {
		d.to.addListenerLocked(d)
	}
}

// synced returns whether the target holds what from held once from synced.
func (d *Derivation[K1, K2, O2, D2, I2, C]) synced() bool { return d.swept.Load() && d.fromSynced() }

// stop stops following from, leaving what it contributed, and stops the expiry of its holds,
// which then hold until they're covered or released.
func (d *Derivation[K1, K2, O2, D2, I2, C]) stop() {
	d.unsubscribe()
	d.to.lock()
	defer d.to.unlock()
	d.stopped = true
	if d.selected != nil {
		d.to.removeListenerLocked(d)
	}
	for _, s := range d.slots {
		if s.held != nil {
			d.to.unscheduleLocked(s.held.expiry)
			s.held.expiry = nil
		}
	}
}

// Remove stops following from and takes back everything the Derivation contributed, ending its holds, for a Derivation
// whose configuration is replaced. The target forgets the Derivation, so a Derivation built and removed leaves nothing
// behind. A removed Derivation grants nothing.
func (d *Derivation[K1, K2, O2, D2, I2, C]) Remove() {
	d.unsubscribe()
	d.to.lock()
	d.removed = true
	for _, s := range d.slots {
		r, ok := s.counted()
		if s.held != nil {
			d.endLocked(&s)
		}
		if !ok {
			continue
		}
		for _, k := range r.slice() {
			d.to.derivedLocked(k, func(f *D2) { d.remove(f, r.value) }, -1)
		}
	}
	d.slots = map[K1]sourceSlot[K2, C]{}
	if d.selected != nil {
		for source := range d.selected.of {
			d.unregisterLocked(source)
		}
		d.to.removeListenerLocked(d)
	}
	d.to.removeSourceLocked(d)
	d.to.unlock()
}

// apply applies k's latest entry (derive).
func (d *Derivation[K1, K2, O2, D2, I2, C]) apply(k K1) { d.applyFrom(k) }

// commitLocked takes next, computed from the source slot read, as source k's real record. While k holds, the field
// counts the hold, and a real record that changes underneath it moves nothing; one that covers the hold ends it in the
// same commit, so the field moves from the held contribution straight to the real one: never both, never neither. So
// does the source object the hold is for going, or another UID replacing it; a hold reserved before its source existed
// is for the first object that appears. Without a hold, the move compares next with the real record before it, so an
// equal one moves nothing.
//
// A Derive keyed by selectors resolves sel, the source's selector, here, under the lock, so the keys are the target's
// as of this commit, and registers it on sel's Terms; a hold moves with the keys it resolves to.
func (d *Derivation[K1, K2, O2, D2, I2, C]) commitLocked(k K1, read any, next record[K2, C], sel GenericSelector[K2], contributes bool) {
	s := d.slots[k]
	if d.selected != nil {
		if contributes {
			next.keys = d.resolveLocked(k, sel, s)
			if s.held != nil {
				d.moveHoldLocked(&s, next.keys)
			}
		} else {
			d.unregisterLocked(k)
		}
	}
	before, had := s.counted()
	if d.selected != nil && (!contributes || !sameSet(s.real.keys, next.keys)) {
		d.selected.placeLocked(k, next.keys, contributes)
	}
	if contributes {
		s.real, s.hasReal = next, true
	} else {
		s.real, s.hasReal = record[K2, C]{}, false
	}
	if s.held != nil {
		switch uid, exists := d.uidOf(read); {
		case s.held.bound && (!exists || uid != s.held.uid):
			d.endLocked(&s)
		case !s.held.bound && exists:
			s.held.uid, s.held.bound = uid, true
		}
	}
	switch {
	case s.held == nil:
		d.moveLocked(before, had, next, contributes)
	case contributes && d.covers(next.value, s.held.record.value):
		d.endLocked(&s)
		d.moveLocked(before, had, next, true)
	}
	d.storeSlotLocked(k, s)
}

// remove takes c out of fields, with the zero C's Update.
func (d *Derivation[K1, K2, O2, D2, I2, C]) remove(fields *D2, c C) {
	var zero C
	d.update(fields, zero, c)
}

// moveSetLocked moves a source's contribution from the keys of prev to those of next, many, through a set.
func (d *Derivation[K1, K2, O2, D2, I2, C]) moveSetLocked(prev, next record[K2, C], same bool) {
	removed, added := diffSets(prev.keys, next.keys)
	for _, k := range removed {
		d.to.derivedLocked(k, func(f *D2) { d.remove(f, prev.value) }, -1)
	}
	if !same {
		gone := make(map[K2]struct{}, len(removed)+len(added))
		for _, k := range added {
			gone[k] = struct{}{}
		}
		for _, k := range next.keys.slice() {
			if _, ok := gone[k]; !ok {
				d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, prev.value) }, 0)
			}
		}
	}
	var zero C
	for _, k := range added {
		d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, zero) }, 1)
	}
}

// manyKeys returns whether a move from prev to next goes through a set: either record holds more keys than linearMax
// across a change of value or keys, or a persistent Map's keys, a Containing source's, which a record ranges only as a
// set.
func manyKeys[K comparable, C any](prev record[K, C], had bool, next record[K, C], contributes bool) bool {
	if prev.keys.many.Len() > 0 || next.keys.many.Len() > 0 {
		return true
	}
	return had && contributes && prev.set && next.set && (prev.keys.len() > linearMax || next.keys.len() > linearMax)
}

// sameSlice returns whether a and b are one slice.
func sameSlice[K any](a, b []K) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// sameSet returns whether a and b are one set of keys: one slice, or one version of a persistent Map.
func sameSet[K comparable](a, b keySet[K]) bool {
	if a.many.Len() != 0 || b.many.Len() != 0 {
		return a.many.root == b.many.root
	}
	return sameSlice(a.few, b.few)
}

// diffSets returns the keys of prev not in next, and those of next not in prev, as diff does for slices.
func diffSets[K comparable](prev, next keySet[K]) (removed, added []K) {
	if prev.many.Len() == 0 && next.many.Len() == 0 {
		return diff(prev.few, next.few)
	}
	prevHas, nextHas := lookupOf(prev), lookupOf(next)
	for _, k := range prev.slice() {
		if !nextHas(k) {
			removed = append(removed, k)
		}
	}
	for _, k := range next.slice() {
		if !prevHas(k) {
			added = append(added, k)
		}
	}
	return removed, added
}

// lookupOf returns s's has, through a set for a long slice, so that a diff with a persistent Map's keys costs O(n).
func lookupOf[K comparable](s keySet[K]) func(K) bool {
	if s.many.Len() != 0 || len(s.few) <= linearMax {
		return s.has
	}
	in := make(map[K]struct{}, len(s.few))
	for _, k := range s.few {
		in[k] = struct{}{}
	}
	return func(k K) bool { _, ok := in[k]; return ok }
}

// moveLocked moves a source's contribution from prev to next, dispatching to Update as Contribution describes: a key
// in both takes next in place of prev, a key prev alone holds takes prev out, and a key next alone holds takes next in.
func (d *Derivation[K1, K2, O2, D2, I2, C]) moveLocked(prev record[K2, C], had bool, next record[K2, C], contributes bool) {
	if !next.set && had && contributes && prev.key == next.key {
		if d.equal(prev.value, next.value) {
			return
		}
		d.to.derivedLocked(next.key, func(f *D2) { d.update(f, next.value, prev.value) }, 0)
		return
	}
	same := !had || !contributes || d.equal(prev.value, next.value)
	if had && contributes && prev.set && next.set && sameSet(prev.keys, next.keys) {
		// The same keys, as a selector that resolves as it did keeps them: each takes next in place of prev.
		if !same {
			for _, k := range next.keys.slice() {
				d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, prev.value) }, 0)
			}
		}
		return
	}
	if manyKeys(prev, had, next, contributes) {
		// A source that starts or stops contributing moves its keys from or to none.
		if !had {
			prev = record[K2, C]{set: true}
		}
		if !contributes {
			next = record[K2, C]{set: true}
		}
		d.moveSetLocked(prev, next, same)
		return
	}
	if had {
		for i := range prev.len() {
			k := prev.at(i)
			switch {
			case !contributes || !next.has(k):
				d.to.derivedLocked(k, func(f *D2) { d.remove(f, prev.value) }, -1)
			case !same:
				d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, prev.value) }, 0)
			}
		}
	}
	if contributes {
		var zero C
		for i := range next.len() {
			if k := next.at(i); !had || !prev.has(k) {
				d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, zero) }, 1)
			}
		}
	}
}
