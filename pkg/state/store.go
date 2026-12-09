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

// Package state keeps the objects in a cluster and the fields Karpenter derives about them, holds among them, in
// stores: maps from a key to an entry {Object, Derived}. It knows no object kinds.
package state

import (
	"fmt"
	"iter"
	"reflect"
	"slices"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Entry describes one object: the object itself, and the fields Derivations compute about it from other stores, holds
// among them.
type Entry[O, D any] struct {
	// Object is what the entry is about: an API object in an object store, a Go type a feed reports in a store from
	// NewStore, or the zero O for an entry of such a store that exists only by its contributions.
	Object O
	// Derived are the fields computed from other stores, written only by Derivations, and the holds Reserve makes on
	// them.
	Derived D
	// versions are the versions of the Derived fields commits changed, which VersionOf reads.
	versions fieldVersions
	// objectVersion is the version the store gave Object when it applied it, from the counter its field versions take
	// theirs from, so that two reads of an entry hold one object exactly when their objectVersions are equal.
	objectVersion uint64
}

// Equal reports whether e and o are one version of an entry: the same object as the store applied it, and every
// Derived field at the same version (VersionOf). It compares no object or field, so it's as cheap for any O and D: a
// store's touch, or a commit that left every field as it was, changes no version.
func (e Entry[O, D]) Equal(o Entry[O, D]) bool {
	return e.objectVersion == o.objectVersion && e.versions.same(o.versions)
}

// EntryTile returns the Tile of store's entries that is the whole entry, for a DeriveFrom whose key or contribution
// reads the entry's Derived fields, such as a NodeClaim's cost onto its NodePool, which reads the NodeClaim's own
// Derived.Cost. A DeriveFrom of it recomputes on every change and touch without comparing tiles: an entry moves on
// nearly every change, so keeping what to compare with costs more than the recomputes it saves. A DeriveFrom that
// reads less takes a narrower Tile, as one that reads only the object takes ObjectTile.
func EntryTile[K comparable, O, D any](store Reader[K, O, D]) *Tile[K, O, D, Entry[O, D]] {
	t := TileOf(store, func(_ K, e Entry[O, D]) Entry[O, D] { return e })
	t.entry = true
	return t
}

// Change is a change of one key's entry. Existed and Exists say whether the entry existed before and after.
type Change[K comparable, O, D any] struct {
	Key             K
	Old, New        Entry[O, D]
	Existed, Exists bool
	// touched is whether a sweep's touch made the change, which changes nothing, so that a DeriveFrom compares the
	// entry with the one its record was computed from rather than skip it from the change alone.
	touched bool
}

// slot is what a store keeps under a key: the entry, and whether it exists. A key's Derived can wait in a slot for the
// object, such as the pods bound to a Node the store hasn't seen yet. A slot never changes once stored.
type slot[O, D any] struct {
	entry  Entry[O, D]
	exists bool
	// fed is whether a feed reports the entry's object, in a store from NewStore, whose entry exists while it's fed or
	// contributed to.
	fed bool
	// gone are the UIDs an object store removed under the key while its source still holds them, so that a stale read
	// of one is dropped.
	gone []types.UID // bounded: objects removed under one name that the source still holds, normally 0-1
}

// core is a store's state, shared by its Reader and its Store.
type core[K comparable, O, D any] struct {
	slots sync.Map // K -> *slot[O, D]

	mu sync.Mutex
	// refs counts each key's contributions, holds among them, under mu.
	refs        map[K]int
	subscribers []*func(Change[K, O, D])
	// pending are the changes made under mu, notified once it's released.
	pending []Change[K, O, D]
	// objects follows an object store's source, the overlay's Source of its kind; it's nil in a store from NewStore.
	objects feed
	// sources are the Derivations into the store, by Derivation; it's synced once they are.
	sources map[any]func() bool
	// stops are what Close stops, by owner: each Derivation into the store and the expiry timer.
	stops map[any]func()
	// gones are told of each key whose object goes, by owner: each Derivation into the store, which ends the holds
	// there.
	gones map[any]func(K)
	// closed is whether Close ran.
	closed bool
	// indexes are the store's Indexes, kept under mu.
	indexes []indexer[K, O, D]
	// listeners are the Derivations keyed by selectors onto the store, told under mu of the Terms each write touches.
	listeners []termListener[K]
	// watched counts the Terms the listeners register on, by each Term's Index, under mu: a write builds the Terms of
	// only the indexes some selector registers on, so that one that moves an entry under an index no selector reads, such
	// as a pod binding to a Node, touches nothing.
	watched map[any]int
	// equal is whether Feed's object equals the one held, which Feed then doesn't set: WithEqual's, or
	// reflect.DeepEqual.
	equal func(a, b O) bool
	// clock is what holds expire on, through expiry.
	clock  clock.WithDelayedExecution
	expiry expiry[K]
	// fields are the Derived fields the Derivations into the store write, each once, under mu.
	fields []*derivedField[D]
	// version is the store's newest version, under mu: each object the store applies, and each field a commit changes,
	// takes the next.
	version uint64
}

// Reader reads a store: Get, List, Synced, and Source, the one way to follow it. pkg/cluster exports Readers, so that a
// store's entries are written only by the writers the model names.
type Reader[K comparable, O, D any] struct{ s *core[K, O, D] }

// Store is a store and its writes: Feed, of a store from NewStore. A Derivation's target and an Index's take a Store; a
// hold is reserved through the *Derivation it holds against.
type Store[K comparable, O, D any] struct{ Reader[K, O, D] }

func newCore[K comparable, O, D any](clk clock.WithDelayedExecution) *core[K, O, D] {
	c := &core[K, O, D]{refs: map[K]int{}, sources: map[any]func() bool{}, stops: map[any]func(){}, gones: map[any]func(K){},
		clock: clk, equal: func(a, b O) bool { return reflect.DeepEqual(a, b) }}
	c.stops[&c.expiry] = c.stopExpiry
	return c
}

// NewStore returns a store of Go types a feed reports, such as a PVC's resolved driver, or of keys alone, such as the
// singleton Cluster{} or a NodePool's unhealthy Node counts: an entry exists while a feed reports its object (Feed) or something
// contributes to it, a Derivation or a hold. An entry that exists only by its contributions holds the zero O, so its
// reader reads its key. Its holds expire on the clock WithClock gives, or on the real clock;
// Feed compares objects by WithEqual's func, or by reflect.DeepEqual. It takes no other option, and panics naming one. An O that's a client.Object panics: an API object's store is an
// object store, and a NewStore object never reaches a client write.
func NewStore[K comparable, O, D any](opts ...StoreOption) *Store[K, O, D] {
	if t := reflect.TypeFor[O](); t.Implements(reflect.TypeFor[client.Object]()) {
		panic(fmt.Sprintf("NewStore of %s, a client.Object: an API object's store is an object store", t))
	}
	var clk clock.WithDelayedExecution = clock.RealClock{}
	var equal func(a, b O) bool
	for _, opt := range opts {
		switch o := opt.(type) {
		case clockOption:
			clk = o.clock
		case equalOption[O]:
			equal = o.equal
		default:
			panic(fmt.Sprintf("%T doesn't configure a store from NewStore of %s", opt, reflect.TypeFor[O]()))
		}
	}
	c := newCore[K, O, D](clk)
	if equal != nil {
		c.equal = equal
	}
	return &Store[K, O, D]{Reader[K, O, D]{c}}
}

// Get returns key's entry, and whether it exists. An entry that doesn't exist can hold Derived contributions waiting
// for its object, which Get returns. The object is a deep copy, which the caller may change: it writes the object
// through the client. With client.UnsafeDisableDeepCopy in opts, Get returns the store's own object instead, for a
// read that only reads. Derived is never copied:
// it's shared and never changes. Get takes no other option, and panics naming one.
func (r Reader[K, O, D]) Get(key K, opts ...client.GetOption) (Entry[O, D], bool) {
	e, ok := r.get(key)
	if !getOptionsOf(opts) {
		e.Object = deepCopy(e.Object)
	}
	return e, ok
}

// get returns key's entry as Get does, without copying it.
func (r Reader[K, O, D]) get(key K) (Entry[O, D], bool) {
	v, ok := r.s.slots.Load(key)
	if !ok {
		return Entry[O, D]{}, false
	}
	sl := v.(*slot[O, D])
	return sl.entry, sl.exists
}

// List returns every entry that exists and that opts select. Each entry is from one moment, but different entries may
// be from different moments. Each object is a deep copy unless opts has client.UnsafeDisableDeepCopy, as
// Get's are. It
// takes the options listOptionsOf parses: a label selector, a scan, and client.UnsafeDisableDeepCopy. Matching a field
// is an Index's List.
func (r Reader[K, O, D]) List(opts ...client.ListOption) iter.Seq2[K, Entry[O, D]] {
	o := listOptionsOf[O](opts)
	return func(yield func(K, Entry[O, D]) bool) {
		for k, e := range r.list() {
			if !o.matches(e.Object) {
				continue
			}
			if !o.unsafeDisableDeepCopy {
				e.Object = deepCopy(e.Object)
			}
			if !yield(k, e) {
				return
			}
		}
	}
}

// list returns every entry that exists, as List does, without copying it.
func (r Reader[K, O, D]) list() iter.Seq2[K, Entry[O, D]] {
	return func(yield func(K, Entry[O, D]) bool) {
		r.s.slots.Range(func(k, v any) bool {
			sl := v.(*slot[O, D])
			return !sl.exists || yield(k.(K), sl.entry)
		})
	}
}

// deepCopy returns a copy of obj that a reader may change: obj.DeepCopy() for an O with that method, as every API
// object has, and obj itself otherwise. An O without DeepCopy is a Go type a feed reports: a value, which assignment
// copies, or one whose readers never change what it references.
func deepCopy[O any](obj O) O {
	if c, ok := any(obj).(interface{ DeepCopy() O }); ok {
		return c.DeepCopy()
	}
	return obj
}

// subscribe calls fn with each change of an entry that exists before or after it, and returns a func that stops it. fn
// runs on the goroutine that made the change, after the store's lock is released, so it must be cheap and never block:
// it updates a counter or enqueues. A closed store keeps no subscribers, so subscribe to one calls fn with nothing.
func (r Reader[K, O, D]) subscribe(fn func(Change[K, O, D])) func() {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return func() {}
	}
	sub := &fn
	s.subscribers = append(slices.Clip(s.subscribers), sub)
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.subscribers = slices.DeleteFunc(slices.Clone(s.subscribers), func(other *func(Change[K, O, D])) bool { return other == sub })
	}
}

// Synced returns whether the store holds what its sources held when it started: an object store has applied every key
// its source held once it synced, and every Derivation into the store has applied its source's entries.
func (r Reader[K, O, D]) Synced() bool {
	s := r.s
	if s.objects != nil && !s.objects.synced() {
		return false
	}
	// A Derivation can add a source while a caller polls; read the sources under the lock, and call them after it,
	// since each reads another store.
	s.mu.Lock()
	sources := make([]func() bool, 0, len(s.sources))
	for _, synced := range s.sources {
		sources = append(sources, synced)
	}
	s.mu.Unlock()
	for _, synced := range sources {
		if !synced() {
			return false
		}
	}
	return true
}

// touch stores key's entry again in a new slot and notifies its subscribers, so that the Derivations from the store
// recompute key's contribution: a store's sweep does, so that it reports synced only once the Derivations from it ran
// for every object it held.
func (c *core[K, O, D]) touch(key K) {
	c.mu.Lock()
	cur, ok := c.load(key)
	if !ok || !cur.exists {
		c.mu.Unlock()
		return
	}
	next := *cur
	c.slots.Store(key, &next)
	c.pending = append(c.pending, Change[K, O, D]{Key: key, Old: cur.entry, New: next.entry, Existed: true, Exists: true, touched: true})
	c.unlock()
}

// Close stops everything that keeps the store current or holds a timer on it, and everything that follows it: an
// object store stops following its source, each Derivation into it stops following its source, after which the holds
// against it don't expire, and its expiry timer stops, after which no hold expires. It drops every subscriber, so each
// Derivation from it and each Source a controller follows sees no change from it again, and a later subscriber is never
// added. The entries stay as they were. It's idempotent.
func (s *Store[K, O, D]) Close() {
	c := s.s
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	stops := make([]func(), 0, len(c.stops)+1)
	for _, stop := range c.stops {
		stops = append(stops, stop)
	}
	c.stops = map[any]func(){}
	c.subscribers = nil
	if c.objects != nil {
		stops = append(stops, c.objects.stop)
	}
	c.mu.Unlock()
	// Each stop takes the lock of the store it stops following, or this one's.
	for _, stop := range stops {
		stop()
	}
}

// Feed sets key's object in a store from NewStore, or removes it with the zero object, which drops the entry unless
// something still contributes to it. An object store's source feeds it, so Feed of one panics.
func (s *Store[K, O, D]) Feed(key K, obj O) {
	c := s.s
	if c.objects != nil {
		panic("Feed of an object store")
	}
	c.mu.Lock()
	c.feedLocked(key, obj, !reflect.ValueOf(&obj).Elem().IsZero())
	c.unlock()
}

// unlock releases the lock, notifies the changes made under it, and then arms the expiry timer if a write under it
// moved the timer's deadline, so that nothing calls the clock under the lock.
func (c *core[K, O, D]) unlock() {
	changed, subscribers, arm := c.pending, c.subscribers, c.expiry.rearm
	c.pending, c.expiry.rearm = nil, false
	c.mu.Unlock()
	notify(subscribers, changed)
	if arm {
		c.arm()
	}
}

func (c *core[K, O, D]) load(key K) (*slot[O, D], bool) {
	v, ok := c.slots.Load(key)
	if !ok {
		return &slot[O, D]{}, false
	}
	return v.(*slot[O, D]), true
}

// derivedLocked updates key's Derived field f in the copy of its slot it stores, and adds refs to the key's
// contributions: update replaces the field and shares the rest, changing no map or slice they hold, and f takes a
// new version if it changed. An entry of a store from NewStore exists while it's fed or has a contribution.
func (c *core[K, O, D]) derivedLocked(f *derivedField[D], key K, update func(*D), refs int) {
	cur, _ := c.load(key)
	next := *cur
	update(&next.entry.Derived)
	next.entry.versions = c.versionLocked(f, &cur.entry, &next.entry)
	if c.refs[key] += refs; c.refs[key] == 0 {
		delete(c.refs, key)
	}
	if exists := cur.fed || c.refs[key] != 0; c.objects == nil && exists != cur.exists {
		next.exists = exists
	}
	c.storeLocked(key, cur, &next)
}

// feedLocked sets key's object as objectLocked does, unless it holds an equal one.
func (c *core[K, O, D]) feedLocked(key K, obj O, ok bool) {
	if cur, _ := c.load(key); cur.fed == ok && (!ok || c.equal(cur.entry.Object, obj)) {
		return
	}
	c.objectLocked(key, obj, ok)
}

// objectLocked sets key's object, or removes it with ok false, which drops the entry, unless, in a store from NewStore,
// something still contributes to it; Derived waits for the next object.
func (c *core[K, O, D]) objectLocked(key K, obj O, ok bool) {
	cur, _ := c.load(key)
	next := *cur
	next.fed = ok
	next.exists = ok || (c.objects == nil && c.refs[key] != 0)
	next.entry.Object = obj
	c.version++
	next.entry.objectVersion = c.version
	c.storeLocked(key, cur, &next)
	if cur.fed && !ok {
		c.goneLocked(key)
	}
}

// storeLocked stores next under key, or deletes the slot once its entry doesn't exist and nothing contributes to it,
// and records the change of an entry that existed before or after. It indexes next before storing it, so a reader that
// reads the new slot finds it in the indexes.
func (c *core[K, O, D]) storeLocked(key K, cur, next *slot[O, D]) {
	var touched []Term
	if cur.exists || next.exists {
		touched = c.indexLocked(key, cur, next)
	}
	// The selector Derivations re-resolve the sources on the Terms the write touched once it's stored, in the same
	// commit, so that what they contribute to key lands on the slot stored, and is notified after the write: a write
	// that stores no entry touches nothing.
	if next.exists || c.refs[key] != 0 || len(next.gone) != 0 {
		c.slots.Store(key, next)
	} else {
		c.slots.Delete(key)
	}
	if !cur.exists && !next.exists {
		return
	}
	change := Change[K, O, D]{Key: key, Existed: cur.exists, Exists: next.exists}
	if cur.exists {
		change.Old = cur.entry
	}
	if next.exists {
		change.New = next.entry
	}
	c.appendPendingLocked(change)
	c.touchedLocked(key, touched)
}

// appendPendingLocked adds change to what the unlock notifies, merged into the change before it when that's of the same
// key, which it left existing, and change keeps it existing: one write and what the selector Derivations contribute to
// it in the same commit (touchedLocked) notify as one change, so that a subscriber never sees the entry without them. A
// change that deletes the entry, or one after it, isn't merged, so that every deletion is notified.
func (c *core[K, O, D]) appendPendingLocked(change Change[K, O, D]) {
	if n := len(c.pending); n > 0 {
		if last := &c.pending[n-1]; last.Key == change.Key && last.Exists && change.Existed && change.Exists {
			last.New = change.New
			return
		}
	}
	c.pending = append(c.pending, change)
}

// touchedLocked tells each selector Derivation onto the store of the Terms a write of key touched.
func (c *core[K, O, D]) touchedLocked(key K, touched []Term) {
	if len(touched) == 0 {
		return
	}
	for _, l := range c.listeners {
		l.touchedLocked(key, touched)
	}
}

func notify[K comparable, O, D any](subscribers []*func(Change[K, O, D]), changed []Change[K, O, D]) {
	for _, c := range changed {
		for _, subscriber := range subscribers {
			(*subscriber)(c)
		}
	}
}
