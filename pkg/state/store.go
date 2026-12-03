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

// Entry describes one object: the object itself, the fields Derives and Claims compute about it from other stores,
// and the intent Karpenter keeps about it.
type Entry[O, D, I any] struct {
	// Object is what the entry is about: an API object in an object store, a Go type in a synthetic store.
	Object O
	// Derived are the fields computed from other stores, written only by Derives and Claims.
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
//   - object changes when the entry's object does: in an object store, a new UID or resourceVersion, and not the
//     informer's own copy of a version the overlay held; in a fed store, a new object the feed reports; in a synthetic
//     store, the object built when the entry appears; and in every store, the object arriving or going;
//   - intents[i] changes when the field of the store's i-th intent handle does: an Update that changes it, or its
//     value lapsing.
//
// Nothing else moves it: a Derived change, a touch, or a write to another intent field leaves both versions an Update
// compares as they were. The write count only grows, so a version is never reused, even by a new object under the key.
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

// kind is where a store's objects come from.
type kind int

const (
	// objects are API objects: the newest version of each, through the overlay.
	objects kind = iota
	// fed objects are reported by a feed.
	fed
	// built objects are built from the key while the entry has a contribution.
	built
)

// slot is what a store keeps under a key: the entry, and whether it exists. A key's Derived can wait in a slot for the
// object, such as the pods bound to a Node the store hasn't seen yet. A slot never changes once stored.
type slot[O, D, I any] struct {
	entry  Entry[O, D, I]
	exists bool
	// gone are the UIDs an object store removed under the key while its source still holds them, so that a stale read
	// of one is dropped.
	gone []types.UID // bounded: objects removed under one name that the informer hasn't dropped, normally 0-1
}

// core is a store's state, shared by its Reader and its Store.
type core[K comparable, O, D, I any] struct {
	kind  kind
	build func(K) O

	slots sync.Map // K -> *slot[O, D, I]

	mu sync.Mutex
	// refs counts each key's contributions and claims, under mu.
	refs        map[K]int
	subscribers []*func(Change[K, O, D, I])
	// pending are the changes made under mu, notified once it's released.
	pending []Change[K, O, D, I]
	// feed feeds an object store from its kind's objects.
	feed feeder
	// sources are the Derives into the store, by Derivation; it's synced once they are.
	sources map[any]func() bool
	// stops are what Close stops, by owner: each Derive into the store, the intent lapse timer and each DependsOn that
	// touches the store.
	stops map[any]func()
	// closed is whether Close ran.
	closed bool
	// indexes are the store's Indexes, kept under mu.
	indexes []indexer[K, O, D, I]
	// writes counts the changes of the store's underived data, under mu: each object or intent field change takes the
	// next count as its version.
	writes uint64
	// copyIntent deep-copies an entry's Intent for a read that copies, or is nil for an Intent assignment copies.
	copyIntent func(I) I
	// intentFields are the fields of the store's intent handles, by index: a version's intents and expiry's deadlines
	// name a field by it.
	intentFields []intentField[I] // bounded: the store's intent handles
	// clock is what intent values lapse on, and expiry lapses them, under mu.
	clock  clock.Clock
	expiry expiry[K]
}

// intentField reads the Until of one intent handle's field of an Intent, and clears it.
type intentField[I any] struct {
	until func(*I) time.Time
	clear func(*I)
}

// Reader reads a store: Get, List, Subscribe, Synced, Source and SourceOn. pkg/cluster exports Readers, so that a
// store's entries are written only by the writers the model names.
type Reader[K comparable, O, D, I any] struct{ s *core[K, O, D, I] }

// Store is a store and its writes: a fed store's Feed and FeedAll. A Derive's target, a Claims', an intent handle's and
// an Index's take a Store, and DependsOn re-notifies one.
type Store[K comparable, O, D, I any] struct{ Reader[K, O, D, I] }

func newCore[K comparable, O, D, I any](k kind, build func(K) O) *core[K, O, D, I] {
	c := &core[K, O, D, I]{kind: k, build: build, refs: map[K]int{}, sources: map[any]func() bool{}, stops: map[any]func(){},
		copyIntent: copierOf[I](), clock: clock.RealClock{}}
	c.stops[&c.expiry] = c.stopExpiry
	return c
}

// NewSyntheticStore returns a store of objects built from their keys, such as the singleton Cluster{}: an entry exists
// while it has a contribution, from a Derive or a claim, and holds build(key) as its object. Its intent lapses on the
// real clock; an object store's lapses on the clock WithClock gives.
func NewSyntheticStore[K comparable, O, D, I any](build func(K) O) *Store[K, O, D, I] {
	return &Store[K, O, D, I]{Reader[K, O, D, I]{newCore[K, O, D, I](built, build)}}
}

// NewFedStore returns a store of the objects a feed reports, such as a cloud provider's instance types: an entry exists
// while the feed reports its object. Feed writes them.
func NewFedStore[K comparable, O, D, I any]() *Store[K, O, D, I] {
	return &Store[K, O, D, I]{Reader[K, O, D, I]{newCore[K, O, D, I](fed, nil)}}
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
// object has, and obj itself otherwise. An O without DeepCopy is a synthetic object: a value, which assignment copies,
// or one whose readers never change what it references, such as a cloud provider's instance type.
func deepCopy[O any](obj O) O {
	if c, ok := any(obj).(interface{ DeepCopy() O }); ok {
		return c.DeepCopy()
	}
	return obj
}

// Subscribe calls fn with each change of an entry that exists before or after it, and returns a func that stops it. fn
// runs on the goroutine that made the change, after the store's lock is released, so it must be cheap and never block:
// it updates a counter or enqueues.
func (r Reader[K, O, D, I]) Subscribe(fn func(Change[K, O, D, I])) func() {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	sub := &fn
	s.subscribers = append(slices.Clip(s.subscribers), sub)
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.subscribers = slices.DeleteFunc(slices.Clone(s.subscribers), func(other *func(Change[K, O, D, I])) bool { return other == sub })
	}
}

// Synced returns whether the store holds what its sources held when it started: an object store following an informer
// has applied its first List, and every Derive into the store has applied its source's entries.
func (r Reader[K, O, D, I]) Synced() bool {
	s := r.s
	if s.feed != nil && !s.feed.synced() {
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
// store before it changed, as a changed entry would. The entry is unchanged, so its index values are too. DependsOn is
// its caller.
func (s *Store[K, O, D, I]) touch(key K) {
	c := s.s
	c.mu.Lock()
	cur, ok := c.load(key)
	if !ok || !cur.exists {
		c.mu.Unlock()
		return
	}
	next := *cur
	c.slots.Store(key, &next)
	c.pending = append(c.pending, Change[K, O, D, I]{Key: key, Old: cur.entry, New: next.entry, Existed: true, Exists: true})
	c.unlock()
}

// Close stops everything that keeps the store current or holds a timer on it: an object store stops following its
// source, each Derive into it stops following its own, which stops the expiry timers of the Claims against it, its
// intent lapse timer stops, after which no value lapses, and each DependsOn that touches it stops. The entries stay as
// they were. It's idempotent.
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
	if c.feed != nil {
		stops = append(stops, c.feed.stop)
	}
	c.mu.Unlock()
	// Each stop takes the lock of the store it stops following, or this one's.
	for _, stop := range stops {
		stop()
	}
}

// Feed sets key's object in a fed store, or removes it with the zero object, which drops the entry and its intent.
func (s *Store[K, O, D, I]) Feed(key K, obj O) {
	c := s.s
	c.mu.Lock()
	c.feedLocked(key, obj, !reflect.ValueOf(&obj).Elem().IsZero())
	c.unlock()
}

// FeedAll makes objects the objects of a fed store among the keys in accepts, in one write, such as one NodeClass's
// instance types: an entry in that set that objects leave out drops, and each of objects is set. Each entry is from
// one moment, so a reader sees an entry's old object or its new one.
func (s *Store[K, O, D, I]) FeedAll(in func(K) bool, objects map[K]O) {
	c := s.s
	c.mu.Lock()
	c.slots.Range(func(k, v any) bool {
		if _, ok := objects[k.(K)]; !ok && v.(*slot[O, D, I]).exists && in(k.(K)) {
			var zero O
			c.feedLocked(k.(K), zero, false)
		}
		return true
	})
	for k, obj := range objects {
		c.feedLocked(k, obj, true)
	}
	c.unlock()
}

// unlock releases the lock and notifies the changes made under it.
func (c *core[K, O, D, I]) unlock() {
	changed, subscribers := c.pending, c.subscribers
	c.pending = nil
	c.mu.Unlock()
	notify(subscribers, changed)
}

func (c *core[K, O, D, I]) load(key K) (*slot[O, D, I], bool) {
	v, ok := c.slots.Load(key)
	if !ok {
		return &slot[O, D, I]{}, false
	}
	return v.(*slot[O, D, I]), true
}

// derivedLocked replaces key's Derived with what update returns, and adds refs to the key's contributions. compare
// skips a write that leaves the entry equal, for a caller that doesn't know whether update changes it. A synthetic
// store's entry built from its key exists while it has a contribution.
func (c *core[K, O, D, I]) derivedLocked(key K, update func(D) D, refs int, compare bool) {
	cur, _ := c.load(key)
	next := *cur
	next.entry.Derived = update(cur.entry.Derived)
	if c.refs[key] += refs; c.refs[key] == 0 {
		delete(c.refs, key)
	}
	if c.kind == built {
		if exists := c.refs[key] != 0; exists != cur.exists {
			next.exists = exists
			var zero I
			next.entry.Intent = zero
			next.entry.version = c.objectVersionLocked()
			c.dropDeadlinesLocked(key)
			if exists {
				next.entry.Object = c.build(key)
			} else {
				var none O
				next.entry.Object = none
			}
		}
	}
	if compare && refs == 0 && reflect.DeepEqual(cur.entry.Derived, next.entry.Derived) {
		return
	}
	c.storeLocked(key, cur, &next)
}

// feedLocked sets key's object as objectLocked does, unless it holds an equal one.
func (c *core[K, O, D, I]) feedLocked(key K, obj O, ok bool) {
	if cur, _ := c.load(key); cur.exists == ok && (!ok || reflect.DeepEqual(cur.entry.Object, obj)) {
		return
	}
	c.objectLocked(key, obj, ok)
}

// objectLocked sets key's object, or removes it with ok false, which drops the entry and its intent; Derived waits for
// the next object. A new object takes a new object version, as does one that arrives or goes; the informer's own copy
// of the version the store holds, with its UID and resourceVersion, keeps it.
func (c *core[K, O, D, I]) objectLocked(key K, obj O, ok bool) {
	cur, _ := c.load(key)
	next := *cur
	next.exists = ok
	next.entry.Object = obj
	switch {
	case !ok:
		var zero I
		next.entry.Intent = zero
		next.entry.version = c.objectVersionLocked()
		c.dropDeadlinesLocked(key)
	case !cur.exists || !sameVersion(cur.entry.Object, obj):
		v := c.objectVersionLocked()
		v.intents = cur.entry.version.intents
		next.entry.version = v
	}
	c.storeLocked(key, cur, &next)
}

// objectVersionLocked returns the version of an entry whose object just changed, with no intent field written.
func (c *core[K, O, D, I]) objectVersionLocked() version {
	c.writes++
	return version{object: c.writes}
}

// sameVersion returns whether a and b are one version of one API object, by UID and resourceVersion. Objects that
// aren't API objects, such as a fed store's, and an object without a resourceVersion, are never the same version.
func sameVersion[O any](a, b O) bool {
	x, ok := any(a).(metav1.Object)
	if !ok {
		return false
	}
	y := any(b).(metav1.Object)
	return x.GetUID() == y.GetUID() && x.GetResourceVersion() != "" && x.GetResourceVersion() == y.GetResourceVersion()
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
	if cur.exists || next.exists {
		c.indexLocked(key, next)
	}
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
	c.pending = append(c.pending, change)
}

func notify[K comparable, O, D, I any](subscribers []*func(Change[K, O, D, I]), changed []Change[K, O, D, I]) {
	for _, c := range changed {
		for _, subscriber := range subscribers {
			(*subscriber)(c)
		}
	}
}
