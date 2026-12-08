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
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	// read computes a source key's contribution, and returns the slot it computed it from, for a Derive.
	read func(K1) (slot any, next record[K2, C], sel GenericSelector[K2], contributes bool)
	// applyFrom applies a source key's latest entry for a DeriveFrom, in place of read: it recomputes the contribution
	// only once the entry's tile, or a dep tile it reads, changes.
	applyFrom func(K1)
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
	// follows stop following the stores the Derivation Reads.
	follows []func()
}

// record is what a source contributes: value, to key for a Derive keyed by one, or to each of keys for a Derive keyed by
// a set.
type record[K comparable, C any] struct {
	key   K
	keys  []K // bounded: the keys one source contributes to
	set   bool
	value C
}

// len returns how many keys the record contributes to.
func (r record[K, C]) len() int {
	if r.set {
		return len(r.keys)
	}
	var zero K
	if r.key == zero {
		return 0
	}
	return 1
}

// at returns the i-th key the record contributes to.
func (r record[K, C]) at(i int) K {
	if r.set {
		return r.keys[i]
	}
	return r.key
}

// has returns whether the record contributes to k.
func (r record[K, C]) has(k K) bool {
	if r.set {
		return slices.Contains(r.keys, k)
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

// DeriveOption configures a Derive: FromObject and Reads.
type DeriveOption interface{ deriveOption() }

type fromObject struct{}

func (fromObject) deriveOption() {}

// FromObject is the option of a Derive whose key and value read only the source entry's object, such as a Node's
// NodePool label: it recomputes an entry's contribution only when its object changes, so a change of the entry's
// Derived or Intent, such as a pod binding to a Node, costs a comparison. The source's object type is comparable, as a
// pointer to an API object is, or the Derive panics, as a Derive does with Reads or Affects too, since a change of a
// store it Reads recomputes the source entry while leaving its object as it is. A DeriveFrom reads the object through
// ObjectTile instead.
func FromObject() DeriveOption { return fromObject{} }

// follower is a Reads of a source store keyed by K1.
type follower[K1 comparable, O1, D1, I1 any] interface {
	DeriveOption
	// index indexes src by the Reads' of, and returns it with follow, which keeps the Derive's contributions from src
	// current with the store it reads, touching each key the index holds under a changed key with reindex, the indexes
	// of every Reads of the Derive, and returns a func that stops it and drops the index.
	index(src *core[K1, O1, D1, I1]) (idx indexer[K1, O1, D1, I1], follow func(reindex []indexer[K1, O1, D1, I1]) (stop func()))
}

type reads[K1 comparable, O1, D1, I1 any, K3 comparable, O3, D3, I3 any] struct {
	dep Reader[K3, O3, D3, I3]
	of  func(K1, Entry[O1, D1, I1]) []K3
}

func (reads[K1, O1, D1, I1, K3, O3, D3, I3]) deriveOption() {}

// Reads is the option of a Derive whose value reads dep's entries under the keys of returns of a source entry, such as
// a pod's volume usage, which reads the drivers of the PVCs it mounts: Derive(pods, nodes, key, value, Reads(pvcs,
// mountsOf)). On each change of dep's entry under a key, including one that appears or drops, the Derive recomputes
// the contribution of each source entry that of returns the key for. It indexes the source store by of, so of runs
// under the source store's lock on every change of an entry, and is pure, cheap and never blocks, like a contribution.
// of may read the entries of the stores the Derive Reads, such as a NodeClaim's offering, found through the instance
// type it Reads: each recompute a dep's change triggers re-runs the of of each of the Derive's Reads on the source
// entry, and no other index of the source store, which reads the entry alone, as it was. A recompute that read dep
// before it changed is refused at commit, and the one the change triggers holds; every Derive from the source store
// recomputes the entry, and a Derive that reads no dep compares its unchanged contribution away.
func Reads[K1 comparable, O1, D1, I1 any, K3 comparable, O3, D3, I3 any](dep Reader[K3, O3, D3, I3], of func(K1, Entry[O1, D1, I1]) []K3) DeriveOption {
	return reads[K1, O1, D1, I1, K3, O3, D3, I3]{dep: dep, of: of}
}

func (r reads[K1, O1, D1, I1, K3, O3, D3, I3]) index(src *core[K1, O1, D1, I1]) (indexer[K1, O1, D1, I1], func([]indexer[K1, O1, D1, I1]) func()) {
	idx := newIndex(src, r.of, nil)
	return idx, func(reindex []indexer[K1, O1, D1, I1]) func() {
		unsubscribe := r.dep.Subscribe(func(c Change[K3, O3, D3, I3]) {
			for key := range idx.lookup(c.Key).all() {
				src.touch(key, reindex)
			}
		})
		return func() {
			unsubscribe()
			src.removeIndex(idx)
		}
	}
}

// Keys is a Derive's key: the one key in to that a source entry contributes to, the zero key for none, or the set of
// keys it contributes to, each once, empty for none.
type Keys[K1 comparable, O1, D1, I1 any, K2 comparable] interface {
	func(K1, Entry[O1, D1, I1]) K2 | func(K1, Entry[O1, D1, I1]) []K2 | func(K1, Entry[O1, D1, I1]) GenericSelector[K2]
}

// affector is an Affects of a source store keyed by K1.
type affector[K1 comparable] interface {
	DeriveOption
	// follow follows the store the Affects names, calling touch with each source key a change of it affects, and returns
	// a func that stops it.
	follow(touch func(K1)) (stop func())
}

type affects[K1 comparable, K3 comparable, O3, D3, I3 any] struct {
	dep      Reader[K3, O3, D3, I3]
	affected func(key K3, old, new Entry[O3, D3, I3]) iter.Seq[K1]
}

func (affects[K1, K3, O3, D3, I3]) deriveOption() {}

// Affects is the option of a Derive whose key or value reads dep's entries, and whose sources a change of a dep entry
// affects are found from the change rather than by an index of the sources, such as the NodeClaims a CapacityQuota's
// new selector moves, which a scan of them finds: Derive(nodeClaims, quotas, key, value, field, Affects(quotas, moved)).
// On each change of dep's entry under key, including one that appears or goes, for which old or new is the zero Entry,
// affected returns the keys of the sources whose contribution the change may change, and the Derive recomputes each,
// as a Reads does: it touches the source entry, so a recompute that read dep before the change is refused at commit,
// and the one the touch triggers holds. Each recompute reads dep as it is, so changes delivered out of order still
// converge. affected runs on the goroutine that changed dep, after dep's lock is released, so it may read stores; it
// never blocks. It follows dep until the Derivation stops or is removed.
func Affects[K1 comparable, K3 comparable, O3, D3, I3 any](dep Reader[K3, O3, D3, I3], affected func(key K3, old, new Entry[O3, D3, I3]) iter.Seq[K1]) DeriveOption {
	return affects[K1, K3, O3, D3, I3]{dep: dep, affected: affected}
}

func (a affects[K1, K3, O3, D3, I3]) follow(touch func(K1)) func() {
	return a.dep.Subscribe(func(c Change[K3, O3, D3, I3]) {
		for k := range a.affected(c.Key, c.Old, c.New) {
			touch(k)
		}
	})
}

// Derive keeps one field of the Derived fields of to's entries up to date from from's entries, such as each NodeClaim's
// capacity summed onto its NodePool's Usage. Each entry of from contributes value(key, entry) to the field that field
// points to in the Derived fields under each key that key returns in to, dispatched to the contribution's Update as
// Contribution describes. field returns the address of one field of the fields it's given, as NewIntent's does, such
// as func(f *NodePoolFields) *int { return &f.Drifted }, never the fields themselves: a Derived that is the field alone
// is a one-field struct. A join is a Derive onto an entry, such as a Node onto its NodeClaim's entry.
//
// key returns one key, a zero key meaning an entry contributes to nothing, or a set of keys, a single key being a set
// of one and the zero key the empty set, a key it returns twice counting once. On each recompute of an entry keyed by a
// set, a key in both its old and new sets takes next.Update(field, prev), one only in the old takes
// zero.Update(field, prev), and one only in the new takes next.Update(field, zero), all committed once under to's lock.
//
// key, value and field are pure: key and value read only the source entry, never block and do no I/O. A key or value
// that depends on another store's entries reads them, and the Reads or Affects option recomputes the source entry when
// they change. FromObject is the option of a Derive that reads only the source's object.
//
// Derive applies from's entries before it returns, and each change of from after from's lock is released, so to can
// briefly lag from. to is synced once from is.
func Derive[K1, K2 comparable, O1, D1, I1, O2, D2, I2, F any, C Contribution[F, C], KS Keys[K1, O1, D1, I1, K2]](from Reader[K1, O1, D1, I1], to *Store[K2, O2, D2, I2],
	key KS, value func(K1, Entry[O1, D1, I1]) C, field func(*D2) *F, opts ...DeriveOption) *Derivation[K1, K2, O2, D2, I2, C] {
	cfg := deriveConfigOf[K1, O1, D1, I1](opts)
	var unchanged func(Change[K1, O1, D1, I1]) bool
	if cfg.fromObject {
		if len(cfg.follows)+len(cfg.affected) != 0 {
			panic("a Derive with FromObject and Reads or Affects: a dep's change leaves the source's object as it is")
		}
		unchanged = sameObject[K1, O1, D1, I1]
	}
	cfg.checkFromObject()
	d := newDerivation[K1, K2, O1, D1, I1, O2, D2, I2, F, C](from, to, field, cfg)
	src := from.s
	keyOf, selOf, set := recordKeys[K1, Entry[O1, D1, I1], K2, C](any(key))
	d.set = set
	if selOf != nil {
		d.selected = newSelection[K1, K2]()
	}
	d.read = func(k K1) (any, record[K2, C], GenericSelector[K2], bool) {
		v, ok := src.slots.Load(k)
		if !ok {
			return nil, record[K2, C]{set: set}, nil, false
		}
		sl := v.(*slot[O1, D1, I1])
		if !sl.exists {
			return v, record[K2, C]{set: set}, nil, false
		}
		next, sel, contributes := recordOf(k, sl.entry, keyOf, selOf)
		if !contributes {
			return v, next, nil, false
		}
		next.value = value(k, sl.entry)
		return v, next, sel, true
	}
	startDerivation(d, from, cfg, unchanged)
	return d
}

// deriveConfig is a Derive's options.
type deriveConfig[K1 comparable, O1, D1, I1 any] struct {
	fromObject bool
	follows    []follower[K1, O1, D1, I1]
	affected   []affector[K1]
	expired    func()
}

func deriveConfigOf[K1 comparable, O1, D1, I1 any](opts []DeriveOption) deriveConfig[K1, O1, D1, I1] {
	var cfg deriveConfig[K1, O1, D1, I1]
	for _, opt := range opts {
		switch o := opt.(type) {
		case onExpire:
			cfg.expired = o.fn
		case fromObject:
			cfg.fromObject = true
		case follower[K1, O1, D1, I1]:
			cfg.follows = append(cfg.follows, o)
		case affector[K1]:
			cfg.affected = append(cfg.affected, o)
		default:
			panic(fmt.Sprintf("%T doesn't configure a Derive from a store of %s keyed by %s", opt, reflect.TypeFor[O1](), reflect.TypeFor[K1]()))
		}
	}
	return cfg
}

// checkFromObject panics on FromObject of a store whose object type isn't comparable.
func (cfg deriveConfig[K1, O1, D1, I1]) checkFromObject() {
	if cfg.fromObject && !reflect.TypeFor[O1]().Comparable() {
		panic(fmt.Sprintf("FromObject of a store of %s, which isn't comparable", reflect.TypeFor[O1]()))
	}
}

// sameObject is whether a change of a source entry left its object as it was, a change FromObject skips.
func sameObject[K1 comparable, O1, D1, I1 any](c Change[K1, O1, D1, I1]) bool {
	return c.Existed && c.Exists && any(c.Old.Object) == any(c.New.Object)
}

// newDerivation returns a Derivation from from onto the field field points to in to's entries, without its read.
func newDerivation[K1, K2 comparable, O1, D1, I1, O2, D2, I2, F any, C Contribution[F, C]](from Reader[K1, O1, D1, I1], to *Store[K2, O2, D2, I2],
	field func(*D2) *F, cfg deriveConfig[K1, O1, D1, I1]) *Derivation[K1, K2, O2, D2, I2, C] {
	src := from.s
	d := &Derivation[K1, K2, O2, D2, I2, C]{
		uidOf: func(v any) (types.UID, bool) {
			sl, ok := v.(*slot[O1, D1, I1])
			if !ok || !sl.exists {
				return "", false
			}
			if o, ok := any(sl.entry.Object).(metav1.Object); ok {
				return o.GetUID(), true
			}
			return "", true
		},
		update: func(fields *D2, next, prev C) {
			f := field(fields)
			*f = next.Update(*f, prev)
		},
		equal: func(prev, next C) bool { return next.Equal(prev) },
		current: func(k K1) any {
			v, _ := src.slots.Load(k)
			return v
		},
		fromSynced: from.Synced,
		to:         to.s,
		slots:      map[K1]sourceSlot[K2, C]{},
		covers:     func(real, held C) bool { return real.Covers(held) },
		onExpire:   cfg.expired,
	}
	if any(src) == any(to.s) {
		// A Derive from a store onto itself, such as a Node's repair matches onto its entry, is synced once its sweep is:
		// the store reports its own feed's sync.
		d.fromSynced = func() bool { return true }
	}
	return d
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
		return func(source K1, a A) record[K2, C] { return record[K2, C]{keys: unique(k(source, a)), set: true} }, nil, true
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

// startDerivation registers d as a source of its target, follows the stores its options name, then follows from and
// applies every entry from holds. unchanged, if it isn't nil, returns whether a change of from can't change a
// contribution, which d then skips.
func startDerivation[K1, K2 comparable, O1, D1, I1, O2, D2, I2, C any](d *Derivation[K1, K2, O2, D2, I2, C], from Reader[K1, O1, D1, I1],
	cfg deriveConfig[K1, O1, D1, I1], unchanged func(Change[K1, O1, D1, I1]) bool) {
	src := from.s
	d.to.lock()
	d.addToTargetLocked()
	d.to.unlock()
	// Every Reads' index is built before any follows, so that each touch re-runs the of of each: of may read the stores
	// the Derive Reads.
	reindex := make([]indexer[K1, O1, D1, I1], 0, len(cfg.follows))
	starts := make([]func([]indexer[K1, O1, D1, I1]) func(), 0, len(cfg.follows))
	for _, f := range cfg.follows {
		idx, follow := f.index(src)
		reindex = append(reindex, idx)
		starts = append(starts, follow)
	}
	for _, follow := range starts {
		d.follows = append(d.follows, follow(reindex))
	}
	for _, a := range cfg.affected {
		d.follows = append(d.follows, a.follow(func(k K1) { src.touch(k, reindex) }))
	}
	d.unsubscribe = from.Subscribe(func(c Change[K1, O1, D1, I1]) {
		if unchanged == nil || !unchanged(c) {
			d.apply(c.Key)
		}
	})
	for k := range from.list() {
		d.apply(k)
	}
	d.swept.Store(true)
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

// stop stops following from and the stores it Reads, leaving what it contributed, and stops the expiry of its holds,
// which then hold until they're covered or released.
func (d *Derivation[K1, K2, O2, D2, I2, C]) stop() {
	d.unsubscribe()
	for _, stop := range d.follows {
		stop()
	}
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
	for _, stop := range d.follows {
		stop()
	}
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
		for i := range r.len() {
			d.to.derivedLocked(r.at(i), func(f *D2) { d.remove(f, r.value) }, -1)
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

// apply applies k's latest entry. It computes the contribution without a lock, then commits it under to's lock only if
// from's slot for k is still the one it computed from, and recomputes otherwise, so the last commit for k is from k's
// latest entry. A store's slots never change once stored, so a slot that's still current holds the entry it read.
func (d *Derivation[K1, K2, O2, D2, I2, C]) apply(k K1) {
	if d.applyFrom != nil {
		d.applyFrom(k)
		return
	}
	for {
		read, next, sel, contributes := d.read(k)
		if d.commit(k, read, next, sel, contributes) {
			return
		}
	}
}

// commit commits a contribution of k computed from the slot read, and returns false, committing nothing, if read is no
// longer from's slot for k.
func (d *Derivation[K1, K2, O2, D2, I2, C]) commit(k K1, read any, next record[K2, C], sel GenericSelector[K2], contributes bool) bool {
	return d.commitWith(k, read, next, sel, contributes, nil)
}

// commitWith commits as commit does, and calls committed, if it isn't nil, under to's lock once it commits.
func (d *Derivation[K1, K2, O2, D2, I2, C]) commitWith(k K1, read any, next record[K2, C], sel GenericSelector[K2], contributes bool, committed func()) bool {
	d.to.lock()
	defer d.to.unlock()
	if d.current(k) != read {
		return false
	}
	if !d.removed {
		d.commitLocked(k, read, next, sel, contributes)
		if committed != nil {
			committed()
		}
	}
	return true
}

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
	if d.selected != nil && (!contributes || !sameSlice(s.real.keys, next.keys)) {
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
	removed, added := diff(prev.keys, next.keys)
	for _, k := range removed {
		d.to.derivedLocked(k, func(f *D2) { d.remove(f, prev.value) }, -1)
	}
	if !same {
		gone := make(map[K2]struct{}, len(removed)+len(added))
		for _, k := range added {
			gone[k] = struct{}{}
		}
		for _, k := range next.keys {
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

// sameSlice returns whether a and b are one slice.
func sameSlice[K any](a, b []K) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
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
	if had && contributes && prev.set && next.set && sameSlice(prev.keys, next.keys) {
		// The same keys, as a selector that resolves as it did keeps them: each takes next in place of prev.
		if !same {
			for _, k := range next.keys {
				d.to.derivedLocked(k, func(f *D2) { d.update(f, next.value, prev.value) }, 0)
			}
		}
		return
	}
	if had && contributes && prev.set && next.set && (len(prev.keys) > linearMax || len(next.keys) > linearMax) {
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
