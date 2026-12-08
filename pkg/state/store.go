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

// Package state keeps the objects in a cluster, the fields Karpenter derives about them and what Karpenter decided
// about them, in stores: maps from a key to an entry {Object, Derived, Intent}. It knows no object kinds.
package state

import (
	"context"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Entry describes one object: the object itself, the fields Derives compute about it from other stores, holds among them,
// and the intent Karpenter keeps about it.
type Entry[O, D, I any] struct {
	// Object is what the entry is about: an API object in an object store, a Go type a feed reports in a store from
	// NewStore, or the zero O for an entry of such a store that exists only by its contributions.
	Object O
	// Derived are the fields computed from other stores, written only by Derives, and the holds Reserve makes on them.
	Derived D
	// Intent is what Karpenter decided about the object, written only through intent handles.
	Intent I
	// version is what an intent handle's Update is conditioned on, kept by every copy of the entry.
	version version
}

// version is the version of an entry's underived data, which a conditional intent write is conditioned on: an
// Intent's Update commits only if neither the entry's object nor the handle's own field changed since the entry was
// read. Each is the store's write count when it last changed:
//
//   - object changes when the entry's object does: in an object store, a new UID or resourceVersion, and not
//     another copy of the version it holds, such as the cache's copy of an overlay write; in a store from NewStore, a new object the feed reports; and
//     in every store, the object or the entry arriving or going;
//   - intents[i] changes when the field of the store's i-th intent handle does: an Update that changes it, or its
//     value lapsing.
//
// Nothing else moves it: a Derived change, a recompute that a change of a store a Derive Reads triggers, or a write to
// another intent field leaves both versions an Update compares as they were. The write count only grows, so a version
// is never reused, even by a new object under the key.
type version struct {
	object  uint64
	intents []uint64 // bounded: the store's intent handles; never modified once stored
}

// intent returns the version of the field of the store's id-th intent handle.
func (v version) intent(id int) uint64 {
	if id < len(v.intents) {
		return v.intents[id]
	}
	return 0
}

// withIntent returns v with the id-th intent field at n, in a new slice, since a stored version is never modified.
func (v version) withIntent(id int, n uint64) version {
	intents := make([]uint64, max(len(v.intents), id+1))
	copy(intents, v.intents)
	intents[id] = n
	v.intents = intents
	return v
}

// Change is a change of one key's entry. Existed and Exists say whether the entry existed before and after.
type Change[K comparable, O, D, I any] struct {
	Key             K
	Old, New        Entry[O, D, I]
	Existed, Exists bool
}

// slot is what a store keeps under a key: the entry, and whether it exists. A key's Derived can wait in a slot for the
// object, such as the pods bound to a Node the store hasn't seen yet. A slot never changes once stored.
type slot[O, D, I any] struct {
	entry  Entry[O, D, I]
	exists bool
	// fed is whether a feed reports the entry's object, in a store from NewStore, whose entry exists while it's fed or
	// contributed to.
	fed bool
	// gone are the UIDs an object store removed under the key while its source still holds them, so that a stale read
	// of one is dropped.
	gone []types.UID // bounded: objects removed under one name that the source still holds, normally 0-1
}

// core is a store's state, shared by its Reader and its Store.
type core[K comparable, O, D, I any] struct {
	slots sync.Map // K -> *slot[O, D, I]

	mu sync.Mutex
	// refs counts each key's contributions, holds among them, under mu.
	refs        map[K]int
	subscribers []*func(Change[K, O, D, I])
	// pending are the changes made under mu, notified once it's released.
	pending []Change[K, O, D, I]
	// startFeed, feedSynced and stopFeed are an object store's source's: startFeed waits for it to sync and applies
	// what it holds, feedSynced returns whether it has, and stopFeed stops following it. They're nil in a store from
	// NewStore.
	startFeed  func(ctx context.Context) error
	feedSynced func() bool
	stopFeed   func()
	// sources are the Derives into the store, by Derivation; it's synced once they are.
	sources map[any]func() bool
	// stops are what Close stops, by owner: each Derive into the store and the expiry timer.
	stops map[any]func()
	// gones are told of each key whose object goes, by owner: each Derive into the store, which ends the holds there.
	gones map[any]func(K)
	// closed is whether Close ran.
	closed bool
	// indexes are the store's Indexes, kept under mu.
	indexes []indexer[K, O, D, I]
	// listeners are the Derives keyed by selectors onto the store, told under mu of the Terms each write touches.
	listeners []termListener[K]
	// writes counts the changes of the store's underived data, under mu: each object or intent field change takes the
	// next count as its version.
	writes uint64
	// copyIntent deep-copies an entry's Intent for a read that copies, or is nil for an Intent assignment copies.
	copyIntent func(I) I
	// intentFields are the fields of the store's intent handles, by index: a version's intents and expiry's deadlines
	// name a field by it.
	intentFields []intentField[I] // bounded: the store's intent handles
	// equal is whether Feed's object equals the one held, which Feed then doesn't set: WithEqual's, or
	// reflect.DeepEqual.
	equal func(a, b O) bool
	// clock is what intent values lapse and holds expire on, through expiry.
	clock  clock.WithDelayedExecution
	expiry expiry[K]
}

// intentField reads the Until of one intent handle's field of an Intent, and clears it.
type intentField[I any] struct {
	until func(*I) time.Time
	clear func(*I)
}

// Reader reads a store: Get, List, Subscribe, Synced and Source. pkg/cluster exports Readers, so that a store's entries
// are written only by the writers the model names.
type Reader[K comparable, O, D, I any] struct{ s *core[K, O, D, I] }

// Store is a store and its writes: Feed, of a store from NewStore. A Derive's target, an intent handle's and an Index's
// take a Store; a hold is reserved through the *Derivation it holds against.
type Store[K comparable, O, D, I any] struct{ Reader[K, O, D, I] }

func newCore[K comparable, O, D, I any](clk clock.WithDelayedExecution) *core[K, O, D, I] {
	c := &core[K, O, D, I]{refs: map[K]int{}, sources: map[any]func() bool{}, stops: map[any]func(){}, gones: map[any]func(K){},
		copyIntent: copierOf[I](), clock: clk, equal: func(a, b O) bool { return reflect.DeepEqual(a, b) }}
	c.stops[&c.expiry] = c.stopExpiry
	return c
}

// NewStore returns a store of Go types a feed reports, such as a PVC's resolved driver, or of keys alone, such as the
// singleton Cluster{} or a NodePool's unhealthy Node counts: an entry exists while a feed reports its object (Feed) or something
// contributes to it, a Derive or a hold. An entry that exists only by its contributions holds the zero O, so its
// reader reads its key. Its intent lapses, and its holds expire, on the clock WithClock gives, or on the real clock;
// Feed compares objects by WithEqual's func, or by reflect.DeepEqual. It takes no other option, and panics naming one. An O that's a client.Object panics: an API object's store is an
// object store, and a NewStore object never reaches a client write.
func NewStore[K comparable, O, D, I any](opts ...StoreOption) *Store[K, O, D, I] {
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
	c := newCore[K, O, D, I](clk)
	if equal != nil {
		c.equal = equal
	}
	return &Store[K, O, D, I]{Reader[K, O, D, I]{c}}
}

// Get returns key's entry, and whether it exists. An entry that doesn't exist can hold Derived contributions waiting
// for its object, which Get returns. The object and the Intent are deep copies, which the caller may change: it writes
// the object through the client, and an intent field through its handle's Update. With client.UnsafeDisableDeepCopy
// in opts, Get returns the store's own object and Intent instead, for a read that only reads. Derived is never copied:
// it's shared and never changes. Get takes no other option, and panics naming one.
func (r Reader[K, O, D, I]) Get(key K, opts ...client.GetOption) (Entry[O, D, I], bool) {
	e, ok := r.get(key)
	if !getOptionsOf(opts) {
		e = r.s.copied(e)
	}
	return e, ok
}

// copied returns e with deep copies of its object and its Intent, as a read that copies returns it.
func (c *core[K, O, D, I]) copied(e Entry[O, D, I]) Entry[O, D, I] {
	e.Object = deepCopy(e.Object)
	if c.copyIntent != nil {
		e.Intent = c.copyIntent(e.Intent)
	}
	return e
}

// get returns key's entry as Get does, without copying it.
func (r Reader[K, O, D, I]) get(key K) (Entry[O, D, I], bool) {
	v, ok := r.s.slots.Load(key)
	if !ok {
		return Entry[O, D, I]{}, false
	}
	sl := v.(*slot[O, D, I])
	return sl.entry, sl.exists
}

// List returns every entry that exists and that opts select. Each entry is from one moment, but different entries may
// be from different moments. Each object and Intent is a deep copy unless opts has client.UnsafeDisableDeepCopy, as
// Get's are. It
// takes the options listOptionsOf parses: a label selector, a scan, and client.UnsafeDisableDeepCopy. Matching a field
// is an Index's List.
func (r Reader[K, O, D, I]) List(opts ...client.ListOption) iter.Seq2[K, Entry[O, D, I]] {
	o := listOptionsOf[O](opts)
	return func(yield func(K, Entry[O, D, I]) bool) {
		for k, e := range r.list() {
			if !o.matches(e.Object) {
				continue
			}
			if !o.unsafeDisableDeepCopy {
				e = r.s.copied(e)
			}
			if !yield(k, e) {
				return
			}
		}
	}
}

// list returns every entry that exists, as List does, without copying it.
func (r Reader[K, O, D, I]) list() iter.Seq2[K, Entry[O, D, I]] {
	return func(yield func(K, Entry[O, D, I]) bool) {
		r.s.slots.Range(func(k, v any) bool {
			sl := v.(*slot[O, D, I])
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

// Subscribe calls fn with each change of an entry that exists before or after it, and returns a func that stops it. fn
// runs on the goroutine that made the change, after the store's lock is released, so it must be cheap and never block:
// it updates a counter or enqueues. A closed store keeps no subscribers, so Subscribe to one calls fn with nothing.
func (r Reader[K, O, D, I]) Subscribe(fn func(Change[K, O, D, I])) func() {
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
		s.subscribers = slices.DeleteFunc(slices.Clone(s.subscribers), func(other *func(Change[K, O, D, I])) bool { return other == sub })
	}
}

// Synced returns whether the store holds what its sources held when it started: an object store has applied every key
// its source held once it synced, and every Derive into the store has applied its source's entries.
func (r Reader[K, O, D, I]) Synced() bool {
	s := r.s
	if s.feedSynced != nil && !s.feedSynced() {
		return false
	}
	// A Derive can add a source while a caller polls; read the sources under the lock, and call them after it, since
	// each reads another store.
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

// touch stores key's entry again in a new slot and notifies its subscribers, so that the Derives from the store
// recompute key's contribution, for a contribution that reads another store's entry that changed, such as a pod's,
// which reads the drivers of the PVCs it mounts. The new slot refuses the commit of a recompute that read the other
// store before it changed, as a changed entry would. It indexes the entry again in reindex, the indexes of the
// Derive's Reads, so that a Reads' of that reads the stores the Derive follows, such as a NodeClaim's offering, found
// through its instance type, re-runs with them; the store's other indexes read the entry alone, which is as it was. A
// Derive's Reads is its caller.
func (c *core[K, O, D, I]) touch(key K, reindex []indexer[K, O, D, I]) {
	c.mu.Lock()
	cur, ok := c.load(key)
	if !ok || !cur.exists {
		c.mu.Unlock()
		return
	}
	next := *cur
	for _, x := range reindex {
		x.updateLocked(key, &next, nil)
	}
	c.slots.Store(key, &next)
	c.pending = append(c.pending, Change[K, O, D, I]{Key: key, Old: cur.entry, New: next.entry, Existed: true, Exists: true})
	c.unlock()
}

// Close stops everything that keeps the store current or holds a timer on it, and everything that follows it: an
// object store stops following its source, each Derive into it stops following its source and the stores it Reads,
// after which the holds against it don't expire, and its expiry timer stops, after which no value lapses and no
// hold expires. It drops every subscriber, so each Derive from it, each Reads of it and each other Subscribe, such as
// a controller's source, sees no change from it again, and Subscribe to it adds none. The entries stay as they were.
// It's idempotent.
func (s *Store[K, O, D, I]) Close() {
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
	if c.stopFeed != nil {
		stops = append(stops, c.stopFeed)
	}
	c.mu.Unlock()
	// Each stop takes the lock of the store it stops following, or this one's.
	for _, stop := range stops {
		stop()
	}
}

// Feed sets key's object in a store from NewStore, or removes it with the zero object, which drops the entry and its
// intent unless something still contributes to it. An object store's source feeds it, so Feed of one panics.
func (s *Store[K, O, D, I]) Feed(key K, obj O) {
	c := s.s
	if c.startFeed != nil {
		panic("Feed of an object store")
	}
	c.mu.Lock()
	c.feedLocked(key, obj, !reflect.ValueOf(&obj).Elem().IsZero())
	c.unlock()
}

// unlock releases the lock, notifies the changes made under it, and then arms the expiry timer if a write under it
// moved the timer's deadline, so that nothing calls the clock under the lock.
func (c *core[K, O, D, I]) unlock() {
	changed, subscribers, arm := c.pending, c.subscribers, c.expiry.rearm
	c.pending, c.expiry.rearm = nil, false
	c.mu.Unlock()
	notify(subscribers, changed)
	if arm {
		c.arm()
	}
}

func (c *core[K, O, D, I]) load(key K) (*slot[O, D, I], bool) {
	v, ok := c.slots.Load(key)
	if !ok {
		return &slot[O, D, I]{}, false
	}
	return v.(*slot[O, D, I]), true
}

// derivedLocked updates key's Derived in the copy of its slot it stores, and adds refs to the key's contributions:
// update replaces the fields it changes and shares the rest, changing no map or slice they hold. An entry of a store
// from NewStore exists while it's fed or has a contribution: one that appears takes a new object version, and one that
// goes drops its intent.
func (c *core[K, O, D, I]) derivedLocked(key K, update func(*D), refs int) {
	cur, _ := c.load(key)
	next := *cur
	update(&next.entry.Derived)
	if c.refs[key] += refs; c.refs[key] == 0 {
		delete(c.refs, key)
	}
	if exists := cur.fed || c.refs[key] != 0; c.startFeed == nil && exists != cur.exists {
		next.exists = exists
		c.existenceLocked(key, &next)
	}
	c.storeLocked(key, cur, &next)
}

// existenceLocked gives next, whose object or existence just changed, a new object version, keeping its intent
// versions while it exists, and drops the intent of one that doesn't.
func (c *core[K, O, D, I]) existenceLocked(key K, next *slot[O, D, I]) {
	v := c.objectVersionLocked()
	if next.exists {
		v.intents = next.entry.version.intents
	} else {
		var zero I
		next.entry.Intent = zero
		c.dropDeadlinesLocked(key)
	}
	next.entry.version = v
}

// feedLocked sets key's object as objectLocked does, unless it holds an equal one.
func (c *core[K, O, D, I]) feedLocked(key K, obj O, ok bool) {
	if cur, _ := c.load(key); cur.fed == ok && (!ok || c.equal(cur.entry.Object, obj)) {
		return
	}
	c.objectLocked(key, obj, ok)
}

// objectLocked sets key's object, or removes it with ok false, which drops the entry and its intent, unless, in a store
// from NewStore, something still contributes to it; Derived waits for the next object. A new object takes a new object
// version, as does one that arrives or goes; another copy of the version the store holds, with its UID and
// resourceVersion, such as the cache's copy of an overlay write, keeps it.
func (c *core[K, O, D, I]) objectLocked(key K, obj O, ok bool) {
	cur, _ := c.load(key)
	next := *cur
	next.fed = ok
	next.exists = ok || (c.startFeed == nil && c.refs[key] != 0)
	next.entry.Object = obj
	if !next.exists || !cur.exists || cur.fed != ok || !sameVersion(cur.entry.Object, obj) {
		c.existenceLocked(key, &next)
	}
	c.storeLocked(key, cur, &next)
	if cur.fed && !ok {
		c.goneLocked(key)
	}
}

// objectVersionLocked returns the version of an entry whose object just changed, with no intent field written.
func (c *core[K, O, D, I]) objectVersionLocked() version {
	c.writes++
	return version{object: c.writes}
}

// sameVersion returns whether a and b are one version of one API object, by UID and resourceVersion. Objects that
// aren't API objects, such as a fed one, are never the same version.
func sameVersion[O any](a, b O) bool {
	x, ok := any(a).(metav1.Object)
	if !ok {
		return false
	}
	y := any(b).(metav1.Object)
	return x.GetUID() == y.GetUID() && x.GetResourceVersion() == y.GetResourceVersion()
}

// intentLocked replaces the Intent of key's entry with what update returns, if the entry exists, which writes the field
// of the store's id-th intent handle: a write that changes the Intent takes a new version of that field, and makes the
// field lapse at its new Until. Intent about an object the store doesn't hold would outlive it, so it's dropped.
func (c *core[K, O, D, I]) intentLocked(key K, id int, update func(I) I) bool {
	cur, _ := c.load(key)
	if !cur.exists {
		return false
	}
	next := *cur
	next.entry.Intent = update(cur.entry.Intent)
	if reflect.DeepEqual(cur.entry.Intent, next.entry.Intent) {
		return true
	}
	c.writes++
	next.entry.version = cur.entry.version.withIntent(id, c.writes)
	c.storeLocked(key, cur, &next)
	c.lapseLocked(key, id, c.intentFields[id].until(&next.entry.Intent))
	return true
}

// storeLocked stores next under key, or deletes the slot once its entry doesn't exist and nothing contributes to it,
// and records the change of an entry that existed before or after. It indexes next before storing it, so a reader that
// reads the new slot finds it in the indexes.
func (c *core[K, O, D, I]) storeLocked(key K, cur, next *slot[O, D, I]) {
	var touched []Term
	if cur.exists || next.exists {
		touched = c.indexLocked(key, cur, next)
	}
	// The selector Derives re-resolve the sources on the Terms the write touched once it's stored, in the same commit,
	// so that what they contribute to key lands on the slot stored, and is notified after the write: a write that
	// stores no entry touches nothing.
	if next.exists || c.refs[key] != 0 || len(next.gone) != 0 {
		c.slots.Store(key, next)
	} else {
		c.slots.Delete(key)
	}
	if !cur.exists && !next.exists {
		return
	}
	change := Change[K, O, D, I]{Key: key, Existed: cur.exists, Exists: next.exists}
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
// key, which it left existing, and change keeps it existing: one write and what the selector Derives contribute to it
// in the same commit (touchedLocked) notify as one change, so that a subscriber never sees the entry without them. A
// change that deletes the entry, or one after it, isn't merged, so that every deletion is notified.
func (c *core[K, O, D, I]) appendPendingLocked(change Change[K, O, D, I]) {
	if n := len(c.pending); n > 0 {
		if last := &c.pending[n-1]; last.Key == change.Key && last.Exists && change.Existed && change.Exists {
			last.New = change.New
			return
		}
	}
	c.pending = append(c.pending, change)
}

// touchedLocked tells each selector Derive onto the store of the Terms a write of key touched.
func (c *core[K, O, D, I]) touchedLocked(key K, touched []Term) {
	if len(touched) == 0 {
		return
	}
	for _, l := range c.listeners {
		l.touchedLocked(key, touched)
	}
}

func notify[K comparable, O, D, I any](subscribers []*func(Change[K, O, D, I]), changed []Change[K, O, D, I]) {
	for _, c := range changed {
		for _, subscriber := range subscribers {
			(*subscriber)(c)
		}
	}
}
