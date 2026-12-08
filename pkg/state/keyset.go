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
	"cmp"
	"iter"
	"slices"
	"sync/atomic"
)

// keySetMax is the most keys a keySet holds in a slice: beyond it, it holds them in a persistent Map, and goes back to
// a slice once it holds keySetMin or fewer, so that a value whose count of keys hovers around one bound doesn't convert
// on every write.
const (
	keySetMax = 64
	keySetMin = 32
)

// keySet is an Index value's keys, never changed once stored, so that a reader reads them without a lock: a slice while
// they're few, which a change copies and a read ranges over fastest, and a persistent Map beyond keySetMax, which a
// change copies O(log n) of, so that a value many entries return, such as an instance type every NodeClaim in flight
// could launch as, costs each entry's write what it changes rather than a copy of every key. An ordered index's keys
// stay in a slice, in order.
//
// The Map holds each key's sequence, the order it was added in, so that its keys flatten in that order, as a slice
// holds them: a List, which reads each entry, ranges them in the order the store wrote them, which is close to the order
// they sit in memory, where the Map's hash order would visit them at random, at a cache miss each.
type keySet[K comparable] struct {
	few  []K
	many Map[K, uint64]
}

// indexKeys is a keySet as an Index stores it under a value: a version of the value's keys, replaced, never changed, on
// each write, and, for a persistent Map's, its keys flattened to a slice in the order they were added on the first List
// that reads them, which every later List of the version shares, so that a List of a value many entries return ranges
// a slice in that order, as one of few entries' does, and a write still copies only O(log n) of it.
type indexKeys[K comparable] struct {
	set  keySet[K]
	flat atomic.Pointer[[]K]
}

// list yields k's keys for a List: from a slice, a persistent Map's flattened in the order they were added once per
// version.
func (k *indexKeys[K]) list() iter.Seq[K] {
	if k == nil {
		return func(func(K) bool) {}
	}
	if k.set.many.Len() == 0 {
		return slices.Values(k.set.few)
	}
	if flat := k.flat.Load(); flat != nil {
		return slices.Values(*flat)
	}
	flat := inOrder(k.set.many)
	// Two Lists that race each flatten the same keys, and either's slice serves the rest.
	k.flat.CompareAndSwap(nil, &flat)
	return slices.Values(flat)
}

// inOrder returns m's keys ordered by their sequences.
func inOrder[K comparable](m Map[K, uint64]) []K {
	type seqKey struct {
		seq uint64
		key K
	}
	seqs := make([]seqKey, 0, m.Len())
	for key, seq := range m.All() {
		seqs = append(seqs, seqKey{seq: seq, key: key})
	}
	slices.SortFunc(seqs, func(a, b seqKey) int { return cmp.Compare(a.seq, b.seq) })
	keys := make([]K, len(seqs))
	for i, s := range seqs {
		keys[i] = s.key
	}
	return keys
}

// len returns how many keys s holds.
func (s keySet[K]) len() int {
	if s.many.Len() > 0 {
		return s.many.Len()
	}
	return len(s.few)
}

// all yields s's keys: in order for an ordered index's, and in no particular order for a persistent Map's.
func (s keySet[K]) all() iter.Seq[K] {
	if s.many.Len() == 0 {
		return slices.Values(s.few)
	}
	return func(yield func(K) bool) {
		for k := range s.many.All() {
			if !yield(k) {
				return
			}
		}
	}
}

// slice returns s's keys as a slice: its own, or a persistent Map's copied to one.
func (s keySet[K]) slice() []K {
	if s.many.Len() == 0 {
		return s.few
	}
	return s.many.root.appendKeys(make([]K, 0, s.many.Len()))
}

// appendKeys appends n's keys to keys, without the closures All's iterator takes.
func (n *mapNode[K, V]) appendKeys(keys []K) []K {
	if n == nil {
		return keys
	}
	for i := range n.entries {
		keys = append(keys, n.entries[i].key)
	}
	for _, kid := range n.kids {
		keys = kid.appendKeys(keys)
	}
	return keys
}

// has returns whether s holds key.
func (s keySet[K]) has(key K) bool {
	if s.many.Len() > 0 {
		_, ok := s.many.Get(key)
		return ok
	}
	return slices.Contains(s.few, key)
}

// with returns s with key, which it doesn't hold, inserted in order by cmp, or, for a nil cmp, after every key s holds.
// seq is the index's sequence, which it advances for each key it puts in a Map.
func (s keySet[K]) with(key K, cmp func(a, b K) int, seq *uint64) keySet[K] {
	if cmp != nil {
		i, _ := slices.BinarySearchFunc(s.few, key, cmp)
		return keySet[K]{few: slices.Insert(slices.Clip(s.few), i, key)}
	}
	if s.many.Len() > 0 {
		*seq++
		return keySet[K]{many: s.many.Set(key, *seq)}
	}
	// Clip makes append copy, so a reader's keys never change.
	few := append(slices.Clip(s.few), key)
	if len(few) <= keySetMax {
		return keySet[K]{few: few}
	}
	var many Map[K, uint64]
	for _, k := range few {
		*seq++
		many = many.Set(k, *seq)
	}
	return keySet[K]{many: many}
}

// without returns s without key, and whether s held it.
func (s keySet[K]) without(key K) (keySet[K], bool) {
	if s.many.Len() > 0 {
		many := s.many.Delete(key)
		if many.Len() == s.many.Len() {
			return s, false
		}
		if many.Len() > keySetMin {
			return keySet[K]{many: many}, true
		}
		return keySet[K]{few: inOrder(many)}, true
	}
	i := slices.Index(s.few, key)
	if i < 0 {
		return s, false
	}
	return keySet[K]{few: slices.Delete(slices.Clone(s.few), i, i+1)}, true
}
