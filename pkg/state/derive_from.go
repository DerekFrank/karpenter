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
	"maps"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// KeysOf is a DeriveFrom's key, of the source tile: the one key in to that a source contributes to, the zero key for
// none, or the set of keys it contributes to, each once, empty for none, as Keys is a Derive's.
type KeysOf[K1 comparable, T any, K2 comparable] interface {
	func(K1, T) K2 | func(K1, T) []K2 | func(K1, T) GenericSelector[K2]
}

// Dep is a dep of a DeriveFrom: the keys of a dep store each source reads, and the Tile of the dep store it reads
// under them. Make one with With.
type Dep[K1 comparable, T any] struct {
	// tile is the dep's Tile.
	tile any
	// follow returns the dep's state for one Derivation, which applies each source a change of the dep's tile under a
	// key it reads changes with apply.
	follow func(apply func(K1)) depFollower[K1, T]
}

// With is a dep of a DeriveFrom: of(key, tile) returns the keys of dep's store a source reads, of its tile alone, and the
// source's contribution reads dep's tile under each through dep.In.
func With[K1, K3 comparable, T, O3, D3, I3 any, U Equaler[U]](of func(K1, T) []K3, dep *Tile[K3, O3, D3, I3, U]) Dep[K1, T] {
	return Dep[K1, T]{tile: dep, follow: func(apply func(K1)) depFollower[K1, T] {
		t := &tiles[K1, K3, T, O3, D3, I3, U]{of: of, dep: dep, apply: apply, readers: map[K3]map[K1]struct{}{}, reads: map[K1][]K3{}}
		t.unsubscribe = dep.store.Subscribe(func(c Change[K3, O3, D3, I3]) { t.changed(c.Key) })
		return t
	}}
}

// Mosaic is what one source entry's contribution reads: the entry's tile, and the tiles of the dep entries it reads,
// with Source and a dep Tile's In.
type Mosaic[K1 comparable, T any] struct {
	deps  []Dep[K1, T]
	tile  T
	reads []depRead
}

// Source returns the source entry's tile.
func (m Mosaic[K1, T]) Source() T { return m.tile }

// readOf returns what the Mosaic read of dep, or panics for a Tile that isn't a dep of its DeriveFrom.
func (m Mosaic[K1, T]) readOf(dep any) depRead {
	for i, d := range m.deps {
		if d.tile == dep {
			return m.reads[i]
		}
	}
	panic(fmt.Sprintf("In of a Tile that isn't a dep of the DeriveFrom of a source tile of %s", reflect.TypeFor[T]()))
}

// AnyMosaic is a Mosaic, of whatever source, as a dep Tile's In takes.
type AnyMosaic interface {
	readOf(dep any) depRead
}

// In returns the tile of each entry of t's store that m's source reads, by key, in the order its With's of returned
// them, skipping each key the store holds no entry under. It panics for a Mosaic of a DeriveFrom t isn't a dep of.
func (t *Tile[K, O, D, I, T]) In(m AnyMosaic) iter.Seq2[K, T] {
	r := m.readOf(t).(*tileRead[K, T])
	return func(yield func(K, T) bool) {
		for i, k := range r.keys {
			if v := r.values[i]; v.exists && !yield(k, v.tile) {
				return
			}
		}
	}
}

// depRead is what one recompute read of one dep: a *tileRead.
type depRead any

// depFollower is a dep's state for one Derivation: the tile of each dep key a source reads, once per key, and the
// sources that read each.
type depFollower[K1 comparable, T any] interface {
	// read registers source k as a reader of the dep keys of its tile t, and returns their tiles.
	read(k K1, t T) depRead
	// current returns whether each tile r read is still the one held.
	current(r depRead) bool
	// settleLocked registers source k as a reader of exactly the keys r read, or of none once it's gone, under the
	// target's lock, for the read the Derivation committed.
	settleLocked(k K1, r depRead, exists bool)
	stop()
}

// tileValue is a dep's tile under a key, which a Derivation holds once for every source that reads it. A value never
// changes once held: a change of the tile holds a new one, so a read is current while the value it read is held.
type tileValue[U any] struct {
	tile   U
	exists bool
}

// tileRead is what one recompute read of a dep: the dep keys of the source's tile, and the value held under each.
type tileRead[K3 comparable, U any] struct {
	keys   []K3
	values []*tileValue[U]
}

// tiles is one Derivation's state of one dep.
type tiles[K1, K3 comparable, T, O3, D3, I3 any, U Equaler[U]] struct {
	of    func(K1, T) []K3
	dep   *Tile[K3, O3, D3, I3, U]
	apply func(K1)
	// values are the dep's tile under each key a source reads, written under mu and read without it.
	values sync.Map // K3 -> *tileValue[U]
	mu     sync.Mutex
	// readers are the sources that read each key, under mu: a key has a value while it has a reader.
	readers map[K3]map[K1]struct{}
	// reads are the keys each source is a reader of, under mu.
	reads       map[K1][]K3
	unsubscribe func()
}

// changed runs the dep's tile of key's entry once, and, if it isn't equal to the one held, holds it and applies each
// source that reads key. A key no source reads runs nothing.
func (t *tiles[K1, K3, T, O3, D3, I3, U]) changed(key K3) {
	t.mu.Lock()
	readers := t.readers[key]
	if len(readers) == 0 {
		t.mu.Unlock()
		return
	}
	next := t.tileOf(key)
	if v, ok := t.values.Load(key); ok {
		if held := v.(*tileValue[U]); held.exists == next.exists && (!next.exists || held.tile.Equal(next.tile)) {
			t.mu.Unlock()
			return
		}
	}
	t.values.Store(key, next)
	sources := slices.Collect(maps.Keys(readers))
	t.mu.Unlock()
	for _, k := range sources {
		t.apply(k)
	}
}

// tileOf returns a new value of the dep's tile of key's entry as the store holds it.
func (t *tiles[K1, K3, T, O3, D3, I3, U]) tileOf(key K3) *tileValue[U] {
	u, ok := t.dep.value(key)
	return &tileValue[U]{tile: u, exists: ok}
}

func (t *tiles[K1, K3, T, O3, D3, I3, U]) read(k K1, tile T) depRead {
	keys := unique(t.of(k, tile))
	r := &tileRead[K3, U]{keys: keys, values: make([]*tileValue[U], len(keys))}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, key := range keys {
		t.addLocked(key, k)
		v, ok := t.values.Load(key)
		if !ok {
			v = t.tileOf(key)
			t.values.Store(key, v)
		}
		r.values[i] = v.(*tileValue[U])
	}
	return r
}

func (t *tiles[K1, K3, T, O3, D3, I3, U]) current(r depRead) bool {
	read := r.(*tileRead[K3, U])
	for i, key := range read.keys {
		if v, ok := t.values.Load(key); !ok || v.(*tileValue[U]) != read.values[i] {
			return false
		}
	}
	return true
}

func (t *tiles[K1, K3, T, O3, D3, I3, U]) settleLocked(k K1, r depRead, exists bool) {
	var keys []K3
	if exists {
		keys = r.(*tileRead[K3, U]).keys
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, key := range t.reads[k] {
		if !slices.Contains(keys, key) {
			t.removeLocked(key, k)
		}
	}
	for _, key := range keys {
		t.addLocked(key, k)
	}
	if len(keys) == 0 {
		delete(t.reads, k)
		return
	}
	t.reads[k] = slices.Clone(keys)
}

func (t *tiles[K1, K3, T, O3, D3, I3, U]) addLocked(key K3, k K1) {
	readers, ok := t.readers[key]
	if !ok {
		readers = map[K1]struct{}{}
		t.readers[key] = readers
	}
	if _, ok := readers[k]; ok {
		return
	}
	readers[k] = struct{}{}
	t.reads[k] = append(t.reads[k], key)
}

// removeLocked drops k as a reader of key, and key's value once nothing reads it.
func (t *tiles[K1, K3, T, O3, D3, I3, U]) removeLocked(key K3, k K1) {
	readers := t.readers[key]
	delete(readers, k)
	if len(readers) == 0 {
		delete(t.readers, key)
		t.values.Delete(key)
	}
}

func (t *tiles[K1, K3, T, O3, D3, I3, U]) stop() { t.unsubscribe() }

// tiled is what a source's committed record was computed from: its tile, whether it existed, and what it read of each
// dep. A source's tiled never changes once stored.
type tiled[T any] struct {
	tile   T
	exists bool
	reads  []depRead
}

// committedTiles holds what each source's committed record was computed from, written under the target's lock, read
// without it. A source keeps its holder while it has a record, so that a commit stores no new map entry. A DeriveFrom
// with deps holds a tiled per commit. One without holds the source store's slot the record was computed from, which
// the store never changes once stored, so that a commit allocates nothing: a change that leaves the slot as it was is
// unchanged, and any other runs the tile of the committed slot's entry again to compare.
type committedTiles[K1 comparable, O1, D1, I1 any, T Equaler[T]] struct {
	m sync.Map // K1 -> *committedHolder
	// source is the source Tile, and bySlot whether the records are its slots, for a DeriveFrom without deps.
	source *Tile[K1, O1, D1, I1, T]
	bySlot bool
}

// committedHolder is one source's committed record: its slot, for a DeriveFrom without deps, or its tiled.
type committedHolder[O1, D1, I1, T any] struct {
	slot  atomic.Pointer[slot[O1, D1, I1]]
	tiled atomic.Pointer[tiled[T]]
}

// unchanged returns whether the source slot v of k, of tile t, and the dep tiles its committed record read, are what
// that record was computed from, with current saying whether dep tiles a record read are still held.
func (c *committedTiles[K1, O1, D1, I1, T]) unchanged(k K1, v any, t T, exists bool, current func([]depRead) bool) bool {
	h, _ := c.m.Load(k)
	holder, _ := h.(*committedHolder[O1, D1, I1, T])
	if c.bySlot {
		var last *slot[O1, D1, I1]
		if holder != nil {
			last = holder.slot.Load()
		}
		switch {
		case last == nil:
			return !exists
		case !exists:
			return false
		case any(last) == v:
			return true
		}
		return c.source.fn(k, last.entry).Equal(t)
	}
	var last *tiled[T]
	if holder != nil {
		last = holder.tiled.Load()
	}
	if last == nil {
		return !exists
	}
	return last.exists == exists && (!exists || last.tile.Equal(t)) && current(last.reads)
}

// store holds k's committed record, of the source slot v, of tile t, and of reads, or drops k's for a source that's
// gone.
func (c *committedTiles[K1, O1, D1, I1, T]) store(k K1, v any, t T, exists bool, reads []depRead) {
	if !exists {
		if h, ok := c.m.LoadAndDelete(k); ok {
			holder := h.(*committedHolder[O1, D1, I1, T])
			holder.slot.Store(nil)
			holder.tiled.Store(nil)
		}
		return
	}
	h, ok := c.m.Load(k)
	if !ok {
		h, _ = c.m.LoadOrStore(k, new(committedHolder[O1, D1, I1, T]))
	}
	holder := h.(*committedHolder[O1, D1, I1, T])
	if c.bySlot {
		holder.slot.Store(v.(*slot[O1, D1, I1]))
		return
	}
	holder.tiled.Store(&tiled[T]{tile: t, exists: true, reads: reads})
}

// distinctDeps panics for deps that hold a dep Tile twice.
func distinctDeps[K1 comparable, T, O1 any](deps []Dep[K1, T]) {
	for i, dep := range deps {
		if slices.ContainsFunc(deps[:i], func(o Dep[K1, T]) bool { return o.tile == dep.tile }) {
			panic(fmt.Sprintf("a DeriveFrom of a store of %s with a dep Tile twice", reflect.TypeFor[O1]()))
		}
	}
}

// DeriveFrom keeps one field of the Derived fields of to's entries up to date from the tiles of source's entries, and
// of the dep entries each reads, as Derive does from a store's entries. key(key, tile) returns the keys in to a source
// contributes to, of its tile alone, as a Derive's key does, and contribution(key, mosaic) is its contribution there: it
// reads the source's tile, mosaic.Source(), and the tile of each dep entry the source reads, dep.In(mosaic), and
// nothing else of either store. field is a Derive's. Each of deps, a With, names the dep keys a source reads, of its
// tile, and the dep store's Tile; a dep's Tile is a dep once. Everything the Derive commits follows from tiles.
//
// A change of a source entry runs the source tile, and only a tile unequal to the one the source's committed record was
// computed from recomputes key and contribution and commits them, dispatched to the contribution's Update as Derive
// does; an equal one, which the Derive compares without the target's lock, commits nothing and notifies no one. A change
// whose entry's tile is equal before and after it is skipped from the change alone. A
// source that holds a hold Reserve granted skips the comparison and commits on every change, so the hold ends when its
// object goes.
//
// A change of a dep entry under a key some source reads runs the dep's tile once, and the Derive holds the value once
// for every source that reads it: an equal one touches nothing, and an unequal one recomputes only the sources that
// read the key. A recompute that read a source or a dep tile before it changed is refused at commit, as a Derive's is.
//
// key, contribution and the tiles are pure and cheap and never block or do I/O, as a Derive's key and value are. The
// Derivation is a Derive's: Reserve, ReserveEach, Set, Release, Remove and Close treat it as they do one, a hold's
// value being a contribution, a C.
func DeriveFrom[K1, K2 comparable, O1, D1, I1 any, T Equaler[T], O2, D2, I2, F any, C Contribution[F, C], KS KeysOf[K1, T, K2]](
	source *Tile[K1, O1, D1, I1, T], to *Store[K2, O2, D2, I2], key KS, contribution func(K1, Mosaic[K1, T]) C, field func(*D2) *F,
	deps ...Dep[K1, T]) *Derivation[K1, K2, O2, D2, I2, C] {
	distinctDeps[K1, T, O1](deps)
	src := source
	d := &Derivation[K1, K2, O2, D2, I2, C]{
		uidOf: src.uidOf,
		update: func(fields *D2, next, prev C) {
			f := field(fields)
			*f = next.Update(*f, prev)
		},
		equal:      func(prev, next C) bool { return next.Equal(prev) },
		current:    src.current,
		fromSynced: src.synced,
		to:         to.s,
		slots:      map[K1]sourceSlot[K2, C]{},
		covers:     func(real, held C) bool { return real.Covers(held) },
	}
	if src.core() == any(to.s) {
		// A Derive from a store onto itself is synced once its sweep is, as Derive's is.
		d.fromSynced = func() bool { return true }
	}
	keyOf, selOf, set := recordKeys[K1, T, K2, C](any(key))
	d.set = set
	if selOf != nil {
		d.selected = newSelection[K1, K2]()
	}
	committed := &committedTiles[K1, O1, D1, I1, T]{source: src, bySlot: len(deps) == 0}
	follows := make([]depFollower[K1, T], len(deps))
	// current returns whether each dep tile reads read is still the one held.
	current := func(reads []depRead) bool {
		for i, f := range follows {
			if !f.current(reads[i]) {
				return false
			}
		}
		return true
	}
	// commit commits a recompute of k from the source slot v under to's lock, if v and the dep tiles it read are still
	// current, and, with compare, k holds a hold or its tiles aren't unchanged. Without it, a recompute of a change that
	// moved the tile commits what may be committed already, which moves no field and notifies no one.
	commit := func(k K1, v any, t T, exists bool, reads []depRead, next record[K2, C], sel GenericSelector[K2], contributes, compare bool) int {
		d.to.lock()
		defer d.to.unlock()
		if d.current(k) != v || exists && !current(reads) {
			// A recompute from a source slot or a dep tile that changed since is refused.
			return tiledRefused
		}
		if d.removed {
			return tiledSkipped
		}
		if d.slots[k].held == nil {
			d.clearMayHold(k)
			if compare && committed.unchanged(k, v, t, exists, current) {
				return tiledSkipped
			}
		}
		d.commitLocked(k, v, next, sel, contributes)
		if d.slots[k].held == nil {
			d.clearMayHold(k)
		}
		for i, f := range follows {
			f.settleLocked(k, reads[i], exists)
		}
		committed.store(k, v, t, exists, reads)
		return tiledCommitted
	}
	// applyTiled applies k's latest entry. compare is whether to compare its tiles with the committed record's first,
	// without the lock, which a change that moved the tile has no need of: the commit compares them again under it.
	applyTiled := func(k K1, compare bool) {
		for ; ; compare = true {
			v, t, exists := src.load(k)
			if compare && !d.mayHoldFor(k) && committed.unchanged(k, v, t, exists, current) {
				return
			}
			next := record[K2, C]{set: set}
			var sel GenericSelector[K2]
			contributes := false
			reads := make([]depRead, len(follows))
			if exists {
				for i, f := range follows {
					reads[i] = f.read(k, t)
				}
				if next, sel, contributes = recordOf(k, t, keyOf, selOf); contributes {
					next.value = contribution(k, Mosaic[K1, T]{deps: deps, tile: t, reads: reads})
				}
			}
			switch commit(k, v, t, exists, reads, next, sel, contributes, compare) {
			case tiledRefused:
				continue
			case tiledSkipped:
				return
			}
			// A change of k stored while the commit ran may have compared its tile with the record before this one and
			// skipped: the commit stands only while its slot is current.
			if src.current(k) == v {
				return
			}
		}
	}
	d.applyFrom = func(k K1) { applyTiled(k, true) }
	for i, dep := range deps {
		follows[i] = dep.follow(d.apply)
	}
	d.to.lock()
	d.addToTargetLocked()
	d.to.unlock()
	for _, f := range follows {
		d.follows = append(d.follows, f.stop)
	}
	// A change of an entry that existed and still does, with its tile equal before and after, is skipped from the change
	// alone, as FromObject skips one that leaves the object as it was: any change that moves the tile is applied, and
	// reads the slot as it is then, without comparing it with the committed record first. A hold needs no change skipped
	// here: a store replaces an object under another UID, which ends the hold, as a removal and an add, neither skipped,
	// and their apply checks the hold.
	d.unsubscribe = src.store.Subscribe(func(c Change[K1, O1, D1, I1]) {
		if c.Existed && c.Exists && src.same(c) {
			return
		}
		applyTiled(c.Key, false)
	})
	for k := range src.keys() {
		d.apply(k)
	}
	d.swept.Store(true)
	return d
}

// What a DeriveFrom's commit did with a recompute.
const (
	tiledRefused = iota
	tiledSkipped
	tiledCommitted
)
