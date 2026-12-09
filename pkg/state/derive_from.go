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
	"sync"
	"sync/atomic"
)

// KeysOf is a DeriveFrom's key, of the source tile: the one key in to that a source contributes to, the zero key for
// none, the set of keys it contributes to, each once, empty for none, or a GenericSelector of them.
type KeysOf[K1 comparable, T any, K2 comparable] interface {
	func(K1, T) K2 | func(K1, T) []K2 | func(K1, T) GenericSelector[K2]
}

// committedSlots holds the source store's slot each source's committed record was computed from, written under the
// target's lock, read without it. A store never changes a slot once stored, so a commit allocates nothing: a change
// that leaves the slot as it was is unchanged, and any other runs the tile of the committed slot's entry again to
// compare. A source keeps its holder while it has a record, so that a commit stores no new map entry.
type committedSlots[K1 comparable, O1, D1 any, T Equaler[T]] struct {
	m      sync.Map // K1 -> *atomic.Pointer[slot]
	source *Tile[K1, O1, D1, T]
}

// unchanged returns whether the source slot v of k, of tile t, is the one k's committed record was computed from, or
// of an equal tile.
func (c *committedSlots[K1, O1, D1, T]) unchanged(k K1, v any, t T, exists bool) bool {
	var last *slot[O1, D1]
	if h, ok := c.m.Load(k); ok {
		last = h.(*atomic.Pointer[slot[O1, D1]]).Load()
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

// store holds k's committed record, of the source slot v, or drops k's for a source that's gone.
func (c *committedSlots[K1, O1, D1, T]) store(k K1, v any, exists bool) {
	if !exists {
		if h, ok := c.m.LoadAndDelete(k); ok {
			h.(*atomic.Pointer[slot[O1, D1]]).Store(nil)
		}
		return
	}
	h, ok := c.m.Load(k)
	if !ok {
		h, _ = c.m.LoadOrStore(k, new(atomic.Pointer[slot[O1, D1]]))
	}
	h.(*atomic.Pointer[slot[O1, D1]]).Store(v.(*slot[O1, D1]))
}

// DeriveFrom keeps one field of the Derived fields of to's entries up to date from the tiles of source's entries, such
// as each NodeClaim's capacity summed onto its NodePool's Usage. Each source entry contributes contribution(key, tile)
// to the field that field points to in the Derived fields under each key key(key, tile) returns in to, dispatched to
// the contribution's Update as Contribution describes. field returns the address of one field of the fields it's
// given, such as func(f *NodePoolFields) *int { return &f.Drifted }, never the fields themselves: a Derived that is
// the field alone is a one-field struct. A join is a DeriveFrom onto an entry, such as a Node onto its NodeClaim's
// entry.
//
// key returns one key, a zero key meaning a source contributes to nothing, a set of keys, a single key being a set of
// one and the zero key the empty set, a key it returns twice counting once, or a GenericSelector, which the commit
// resolves under to's lock. On each recompute of a source keyed by a set, a key in both its old and new sets takes
// next.Update(field, prev), one only in the old takes zero.Update(field, prev), and one only in the new takes
// next.Update(field, zero), all committed once under to's lock.
//
// The tile is the part of the source entry key and contribution read, and nothing else of the store: ObjectTile for
// the object alone, EntryTile for the whole entry, or a TileOf. A tile that depends on another store's entries reads
// them from the source's own entry, where a DeriveFrom of that store carries them, as a pod's Volumes carry its PVCs'
// drivers; a key that depends on them is a GenericSelector, which a write of the target re-resolves.
//
// A change of a source entry runs the source tile, and only a tile unequal to the one the source's committed record was
// computed from recomputes key and contribution and commits them; an equal one, which the Derivation compares without
// the target's lock, commits nothing and notifies no one. A change whose entry's tile is equal before and after it is
// skipped from the change alone, but for a sweep's touch, which is compared with the committed record. A source that
// holds a hold Reserve granted skips the comparison and commits on every change, so the hold ends when its object
// goes. A recompute that read a source slot before it changed is refused at commit, and the change's own recompute
// holds. An EntryTile is never compared: each change and touch of its source recomputes it.
//
// key, contribution, field and the tile are pure and cheap and never block or do I/O. DeriveFrom applies source's
// entries before it returns, and each change of them after source's lock is released, so to can briefly lag source;
// to is synced once source is. Reserve, ReserveEach, Set, SetAt, Release, Remove and Close take the Derivation, a
// hold's value being a contribution, a C.
func DeriveFrom[K1, K2 comparable, O1, D1 any, T Equaler[T], O2, D2, F any, C Contribution[F, C], KS KeysOf[K1, T, K2]](
	source *Tile[K1, O1, D1, T], to *Store[K2, O2, D2], key KS, contribution func(K1, T) C, field func(*D2) *F,
	opts ...DeriveOption) *Derivation[K1, K2, O2, D2, C] {
	cfg := deriveConfigOf[O1](opts)
	keyOf, selOf, set := recordKeys[K1, T, K2, C](any(key))
	how := tiled
	if source.entry {
		how = never
	}
	return derive(source, how, to, keyOf, selOf, set, contribution, field, cfg)
}

// derive is the Derivation of a DeriveFrom, from the tiles of src's entries: keyOf or selOf, whichever
// isn't nil, returns a source's record or selector, of its tile, set is whether the record is keyed by a set, and
// contribution is the record's value. how is how it compares tiles.
func derive[K1, K2 comparable, O1, D1 any, T Equaler[T], O2, D2, F any, C Contribution[F, C]](src *Tile[K1, O1, D1, T],
	how comparing, to *Store[K2, O2, D2], keyOf func(K1, T) record[K2, C], selOf func(K1, T) GenericSelector[K2], set bool,
	contribution func(K1, T) C, field func(*D2) *F, cfg deriveConfig) *Derivation[K1, K2, O2, D2, C] {
	compares := how == tiled
	d := &Derivation[K1, K2, O2, D2, C]{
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
		onExpire:   cfg.expired,
		set:        set,
	}
	if src.core() == any(to.s) {
		// A Derivation from a store onto itself, such as a Node's repair matches onto its entry, is synced once its
		// sweep is: the store reports its own feed's sync.
		d.fromSynced = func() bool { return true }
	}
	if selOf != nil {
		d.selected = newSelection[K1, K2]()
	}
	committed := &committedSlots[K1, O1, D1, T]{source: src}
	// unchanged returns whether k's slot v, of tile t, is what k's committed record was computed from, for a Derivation
	// that compares.
	unchanged := func(k K1, v any, t T, exists bool) bool { return compares && committed.unchanged(k, v, t, exists) }
	// compute computes k's record from the source slot v, of tile t.
	compute := func(k K1, t T, exists bool) (record[K2, C], GenericSelector[K2], bool) {
		if !exists {
			return record[K2, C]{set: set}, nil, false
		}
		next, sel, contributes := recordOf(k, t, keyOf, selOf)
		if contributes {
			next.value = contribution(k, t)
		}
		return next, sel, contributes
	}
	// commit commits a recompute of k from the source slot v under to's lock, if v is still current, and, with compare,
	// k holds a hold or its tile isn't unchanged. Without it, a recompute of a change that moved the tile commits what
	// may be committed already, which moves no field and notifies no one.
	commit := func(k K1, v any, t T, exists bool, next record[K2, C], sel GenericSelector[K2], contributes, compare bool) int {
		d.to.lock()
		defer d.to.unlock()
		if d.current(k) != v {
			// A recompute from a source slot that changed since is refused.
			return tiledRefused
		}
		if d.removed {
			return tiledSkipped
		}
		if d.slots[k].held == nil {
			d.clearMayHold(k)
			if compare && unchanged(k, v, t, exists) {
				return tiledSkipped
			}
		}
		d.commitLocked(k, v, next, sel, contributes)
		if d.slots[k].held == nil {
			d.clearMayHold(k)
		}
		if compares {
			committed.store(k, v, exists)
		}
		return tiledCommitted
	}
	d.recompute = func(k K1) func() bool {
		v, t, exists := src.load(k)
		next, sel, contributes := compute(k, t, exists)
		return func() bool { return commit(k, v, t, exists, next, sel, contributes, false) != tiledRefused }
	}
	// applyTiled applies k's latest entry. compare is whether to compare its tile with the committed record's first,
	// without the lock, which a change that moved the tile has no need of: the commit compares them again under it.
	applyTiled := func(k K1, compare bool) {
		for ; ; compare = true {
			v, t, exists := src.load(k)
			if compare && !d.mayHoldFor(k) && unchanged(k, v, t, exists) {
				return
			}
			next, sel, contributes := compute(k, t, exists)
			switch commit(k, v, t, exists, next, sel, contributes, compare) {
			case tiledRefused:
				continue
			case tiledSkipped:
				return
			}
			// A change of k stored while the commit ran may have compared its tile with the record before this one and
			// skipped: the commit stands only while its slot is current. Without compares, no change skips.
			if !compares || src.current(k) == v {
				return
			}
		}
	}
	d.applyFrom = func(k K1) { applyTiled(k, true) }
	d.to.lock()
	d.field = d.to.fieldLocked(newDerivedField(field))
	d.addToTargetLocked()
	d.to.unlock()
	// A change of an entry that existed and still does, with its tile equal before and after, is skipped from the change
	// alone: any change that moves the tile is applied, and reads the slot as it is then, without comparing it with the
	// committed record first. A hold needs no change skipped here: a store replaces an object under another UID, which
	// ends the hold, as a removal and an add, neither skipped, and their apply checks the hold. A sweep's touch changes
	// nothing, and is applied comparing the slot with the committed record, so that the sweep has applied the key by the
	// time the store reports synced even when the change that moved its tile is still being notified on another goroutine.
	d.unsubscribe = src.store.subscribe(func(c Change[K1, O1, D1]) {
		switch {
		case c.touched:
			applyTiled(c.Key, true)
		case how == never || !c.Existed || !c.Exists || !src.same(c):
			applyTiled(c.Key, false)
		}
	})
	for k := range src.keys() {
		d.apply(k)
	}
	d.swept.Store(true)
	return d
}

// comparing is how a Derivation compares its source's tiles.
type comparing int

const (
	// never compares: an EntryTile, the whole entry, moves on nearly every change, so it recomputes on every change and
	// touch, and keeps no committed record to compare with, which on the cluster benchmarks costs more than it saves.
	never comparing = iota
	// tiled compares a change's tiles, and the tile of the slot an apply reads with the one its committed record was
	// computed from: a DeriveFrom's.
	tiled
)

// What a Derivation's commit did with a recompute.
const (
	tiledRefused = iota
	tiledSkipped
	tiledCommitted
)
