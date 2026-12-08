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
	"hash/maphash"
	"iter"
	"math/bits"
	"slices"
)

// Map is a persistent map from K to V: Set and Delete return a new Map and leave the one they're called on as it was,
// so that a field of a Map, which a reader reads without a lock, never changes under it. Each costs O(log n), copying
// only the path to the key, so that a field many sources each set one key of, such as a NodeClaim's instance types,
// costs a touch of one source what the touch changes, not the whole map. The zero Map is empty.
type Map[K comparable, V any] struct {
	root *mapNode[K, V]
	n    int
}

// mapSeed hashes every Map's keys. A process's Maps share it, so a Map built in one goroutine reads the same in another.
var mapSeed = maphash.MakeSeed()

// mapBits is the hash bits each level of a Map's trie consumes: 32 children per branch.
const mapBits = 5

// mapNode is a branch, whose kids hold the keys whose hash at its level has a bit of bitmap, packed in that bit's
// order, or a leaf, the keys of entries, which share one hash: one key, or the keys whose whole hashes collide.
type mapNode[K comparable, V any] struct {
	bitmap  uint32
	kids    []*mapNode[K, V]
	entries []mapEntry[K, V]
}

type mapEntry[K comparable, V any] struct {
	hash uint64
	key  K
	val  V
}

// Len returns how many keys the map holds.
func (m Map[K, V]) Len() int { return m.n }

// Get returns the value of key, and whether the map holds it.
func (m Map[K, V]) Get(key K) (V, bool) {
	h := maphash.Comparable(mapSeed, key)
	for n, shift := m.root, 0; n != nil; shift += mapBits {
		if n.entries != nil {
			for _, e := range n.entries {
				if e.key == key {
					return e.val, true
				}
			}
			break
		}
		bit := uint32(1) << ((h >> shift) & 31)
		if n.bitmap&bit == 0 {
			break
		}
		n = n.kids[bits.OnesCount32(n.bitmap&(bit-1))]
	}
	var zero V
	return zero, false
}

// All yields each key and its value, in no particular order.
func (m Map[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) { m.root.all(yield) }
}

func (n *mapNode[K, V]) all(yield func(K, V) bool) bool {
	if n == nil {
		return true
	}
	for _, e := range n.entries {
		if !yield(e.key, e.val) {
			return false
		}
	}
	for _, kid := range n.kids {
		if !kid.all(yield) {
			return false
		}
	}
	return true
}

// Set returns the map with key set to val.
func (m Map[K, V]) Set(key K, val V) Map[K, V] {
	root, added := m.root.set(mapEntry[K, V]{hash: maphash.Comparable(mapSeed, key), key: key, val: val}, 0)
	if added {
		m.n++
	}
	m.root = root
	return m
}

func (n *mapNode[K, V]) set(e mapEntry[K, V], shift int) (*mapNode[K, V], bool) {
	if n == nil {
		return &mapNode[K, V]{entries: []mapEntry[K, V]{e}}, true
	}
	if n.entries != nil {
		if i := slices.IndexFunc(n.entries, func(o mapEntry[K, V]) bool { return o.key == e.key }); i >= 0 {
			entries := slices.Clone(n.entries)
			entries[i] = e
			return &mapNode[K, V]{entries: entries}, false
		}
		if n.entries[0].hash == e.hash {
			return &mapNode[K, V]{entries: append(slices.Clip(n.entries), e)}, true
		}
		// Two hashes differ at some bit, so a branch at some level below separates them.
		branch := &mapNode[K, V]{bitmap: uint32(1) << ((n.entries[0].hash >> shift) & 31), kids: []*mapNode[K, V]{n}}
		return branch.set(e, shift)
	}
	bit := uint32(1) << ((e.hash >> shift) & 31)
	i := bits.OnesCount32(n.bitmap & (bit - 1))
	if n.bitmap&bit == 0 {
		return &mapNode[K, V]{bitmap: n.bitmap | bit, kids: slices.Insert(slices.Clip(n.kids), i, &mapNode[K, V]{entries: []mapEntry[K, V]{e}})}, true
	}
	kid, added := n.kids[i].set(e, shift+mapBits)
	kids := slices.Clone(n.kids)
	kids[i] = kid
	return &mapNode[K, V]{bitmap: n.bitmap, kids: kids}, added
}

// Delete returns the map without key.
func (m Map[K, V]) Delete(key K) Map[K, V] {
	root, removed := m.root.delete(maphash.Comparable(mapSeed, key), key, 0)
	if removed {
		m.root, m.n = root, m.n-1
	}
	return m
}

func (n *mapNode[K, V]) delete(h uint64, key K, shift int) (*mapNode[K, V], bool) {
	if n == nil {
		return nil, false
	}
	if n.entries != nil {
		i := slices.IndexFunc(n.entries, func(o mapEntry[K, V]) bool { return o.key == key })
		if i < 0 {
			return n, false
		}
		if len(n.entries) == 1 {
			return nil, true
		}
		return &mapNode[K, V]{entries: slices.Delete(slices.Clone(n.entries), i, i+1)}, true
	}
	bit := uint32(1) << ((h >> shift) & 31)
	if n.bitmap&bit == 0 {
		return n, false
	}
	i := bits.OnesCount32(n.bitmap & (bit - 1))
	kid, removed := n.kids[i].delete(h, key, shift+mapBits)
	if !removed {
		return n, false
	}
	if kid != nil {
		kids := slices.Clone(n.kids)
		kids[i] = kid
		return collapse(&mapNode[K, V]{bitmap: n.bitmap, kids: kids}), true
	}
	if len(n.kids) == 1 {
		return nil, true
	}
	return collapse(&mapNode[K, V]{bitmap: n.bitmap &^ bit, kids: slices.Delete(slices.Clone(n.kids), i, i+1)}), true
}

// collapse returns a branch's only kid in its place when that kid is a leaf, which a lookup finds by its keys at any
// level, so that a map that shrinks keeps no chain of single-kid branches.
func collapse[K comparable, V any](n *mapNode[K, V]) *mapNode[K, V] {
	if len(n.kids) == 1 && n.kids[0].entries != nil {
		return n.kids[0]
	}
	return n
}

// Equal returns whether m and o hold the same keys, with values equal by eq.
func (m Map[K, V]) Equal(o Map[K, V], eq func(a, b V) bool) bool {
	if m.root == o.root {
		return true
	}
	if m.n != o.n {
		return false
	}
	for k, v := range m.All() {
		if ov, ok := o.Get(k); !ok || !eq(v, ov) {
			return false
		}
	}
	return true
}

// Keyed is a contribution of one source's value to a Map field, under its own key, such as an instance type's capacity
// to the NodeClaims that could launch as it: Update sets Key to Value, and the zero Keyed, which removes a source,
// deletes the key it set. It keeps the contribution laws while each key of the field has at most one contributor, as
// Value does for a whole field: a source's own key, such as its store key, is one.
type Keyed[K comparable, V Equaler[V]] struct {
	Key   K
	Value V
	// Set is whether the source contributes: the zero Keyed contributes nothing.
	Set bool
}

// Update returns f with c's key set in place of prev's.
func (c Keyed[K, V]) Update(f Map[K, V], prev Keyed[K, V]) Map[K, V] {
	if prev.Set && (!c.Set || prev.Key != c.Key) {
		f = f.Delete(prev.Key)
	}
	if c.Set {
		f = f.Set(c.Key, c.Value)
	}
	return f
}

// Equal compares the keys, and the values by their own Equal.
func (c Keyed[K, V]) Equal(o Keyed[K, V]) bool {
	return c.Set == o.Set && (!c.Set || (c.Key == o.Key && c.Value.Equal(o.Value)))
}

// Covers returns whether the real contribution sets a key.
func (c Keyed[K, V]) Covers(Keyed[K, V]) bool { return c.Set }
