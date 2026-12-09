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

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Equaler is a value that compares itself with another of its type, as a Tile's value does.
type Equaler[T any] interface {
	Equal(T) bool
}

// Tile is the part of one store's entries that a reader depends on: fn(key, entry) picks it out of each entry, a T,
// and T's Equal reports whether two are the same to the reader. A change of an entry that leaves its tile equal is no
// change to what reads the tile: a Source of it enqueues nothing, and a DeriveFrom of it recomputes nothing. A false
// equal loses a change; a false unequal costs a recompute. fn and Equal are pure and cheap, never block, and only read
// the entry, which is the store's own. A Tile is tied to its store by type, so a DeriveFrom and a Source take only a
// Tile of the store they read. Make one with TileOf, or ObjectTile.
type Tile[K comparable, O, D any, T Equaler[T]] struct {
	store Reader[K, O, D]
	fn    func(K, Entry[O, D]) T
	// entry is whether the tile is the whole entry, EntryTile's, which a DeriveFrom recomputes on every change rather
	// than compare: an entry's tile moves on nearly every change, so comparing it costs more than it saves.
	entry bool
}

// TileOf returns the Tile fn picks out of store's entries.
func TileOf[K comparable, O, D any, T Equaler[T]](store Reader[K, O, D], fn func(K, Entry[O, D]) T) *Tile[K, O, D, T] {
	return &Tile[K, O, D, T]{store: store, fn: fn}
}

// Object is the tile of an entry that is its object, compared by identity, which ObjectTile picks out: a pointer to an
// API object is a new one on each version the store applies, so a change of the entry's Derived, or a touch
// a sweep makes, leaves it equal.
type Object[O comparable] struct{ Object O }

// Equal reports whether o and other are the same object.
func (o Object[O]) Equal(other Object[O]) bool { return o.Object == other.Object }

// ObjectTile returns the Tile of store's entries that is their object, for a reader of the object alone, such as a
// DeriveFrom whose key and contribution read only the object.
func ObjectTile[K comparable, O comparable, D any](store Reader[K, O, D]) *Tile[K, O, D, Object[O]] {
	return TileOf(store, func(_ K, e Entry[O, D]) Object[O] { return Object[O]{Object: e.Object} })
}

// Semantic is a tile value compared as equality.Semantic.DeepEqual compares, for a Tile, such as a controller's
// Source, of a value without an Equal of its own.
type Semantic struct{ V any }

// Equal compares the values semantically.
func (s Semantic) Equal(o Semantic) bool { return equality.Semantic.DeepEqual(s.V, o.V) }

// SemanticTileOf returns the Tile of what fn returns of store's entries, compared semantically.
func SemanticTileOf[K comparable, O, D any](store Reader[K, O, D], fn func(K, Entry[O, D]) any) *Tile[K, O, D, Semantic] {
	return TileOf(store, func(k K, e Entry[O, D]) Semantic { return Semantic{V: fn(k, e)} })
}

// StoreTile is a Tile of a store's entries, whatever its value: what Source narrows a store to.
type StoreTile[K comparable, O, D any] interface {
	reader() Reader[K, O, D]
	// same returns whether a change of an entry that exists before and after it leaves the tile equal.
	same(c Change[K, O, D]) bool
}

func (t *Tile[K, O, D, T]) reader() Reader[K, O, D] { return t.store }

func (t *Tile[K, O, D, T]) same(c Change[K, O, D]) bool {
	return t.fn(c.Key, c.Old).Equal(t.fn(c.Key, c.New))
}

// load returns the store's slot for k, the tile of its entry, and whether the entry exists. The slot is what the
// store holds under k, nil for none, so that a commit can check it's still current.
func (t *Tile[K, O, D, T]) load(k K) (any, T, bool) {
	v, _ := t.store.s.slots.Load(k)
	sl, _ := v.(*slot[O, D])
	if sl == nil || !sl.exists {
		var zero T
		return v, zero, false
	}
	return v, t.fn(k, sl.entry), true
}

// value returns the tile of k's entry as the store holds it, and whether it exists.
func (t *Tile[K, O, D, T]) value(k K) (T, bool) {
	_, v, ok := t.load(k)
	return v, ok
}

// uidOf returns the UID of the source object a slot load returned holds, the empty UID for a source that isn't an API
// object, and whether the source exists.
func (t *Tile[K, O, D, T]) uidOf(v any) (types.UID, bool) {
	sl, ok := v.(*slot[O, D])
	if !ok || !sl.exists {
		return "", false
	}
	if o, ok := any(sl.entry.Object).(metav1.Object); ok {
		return o.GetUID(), true
	}
	return "", true
}

func (t *Tile[K, O, D, T]) current(k K) any {
	v, _ := t.store.s.slots.Load(k)
	return v
}

func (t *Tile[K, O, D, T]) keys() iter.Seq[K] {
	return func(yield func(K) bool) {
		for k := range t.store.list() {
			if !yield(k) {
				return
			}
		}
	}
}

func (t *Tile[K, O, D, T]) synced() bool { return t.store.Synced() }

func (t *Tile[K, O, D, T]) core() any { return t.store.s }
