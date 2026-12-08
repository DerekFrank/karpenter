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
	"slices"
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
type keySet[K comparable] struct {
	few  []K
	many Map[K, struct{}]
}

// len returns how many keys s holds.
func (s keySet[K]) len() int {
	if s.many.Len() > 0 {
		return s.many.Len()
	}
	return len(s.few)
}

// all yields s's keys: in order for an ordered index's.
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

// has returns whether s holds key.
func (s keySet[K]) has(key K) bool {
	if s.many.Len() > 0 {
		_, ok := s.many.Get(key)
		return ok
	}
	return slices.Contains(s.few, key)
}

// with returns s with key, which it doesn't hold, inserted in order by cmp, or, for a nil cmp, anywhere.
func (s keySet[K]) with(key K, cmp func(a, b K) int) keySet[K] {
	if cmp != nil {
		i, _ := slices.BinarySearchFunc(s.few, key, cmp)
		return keySet[K]{few: slices.Insert(slices.Clip(s.few), i, key)}
	}
	if s.many.Len() > 0 {
		return keySet[K]{many: s.many.Set(key, struct{}{})}
	}
	if len(s.few) < keySetMax {
		// Clip makes append copy, so a reader's keys never change.
		return keySet[K]{few: append(slices.Clip(s.few), key)}
	}
	var many Map[K, struct{}]
	for _, k := range s.few {
		many = many.Set(k, struct{}{})
	}
	return keySet[K]{many: many.Set(key, struct{}{})}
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
		few := make([]K, 0, many.Len())
		for k := range many.All() {
			few = append(few, k)
		}
		return keySet[K]{few: few}, true
	}
	i := slices.Index(s.few, key)
	if i < 0 {
		return s, false
	}
	return keySet[K]{few: slices.Delete(slices.Clone(s.few), i, i+1)}, true
}
