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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Index relates each value of type V that an entry of a store returns to the keys of the entries that return it, such
// as the pods that mount each PVC. Make one with NewIndex.
type Index[K comparable, O, D, I any, V comparable] struct {
	s *core[K, O, D, I]
	// values returns an entry's values, and false, with no values, for one whose values can't have moved since they were
	// last computed: an index from NewIndexFrom's, whose tile is equal to the one they were computed from.
	values func(K, Entry[O, D, I]) ([]V, bool)
	// forget drops what values keeps of key, once its entry stops existing, and is nil for an index that keeps nothing.
	forget func(K)
	// of are each indexed key's values, unique, under the store's lock.
	of map[K][]V
	// keys are each value's keys, an *indexKeys replaced, never changed, on each change, so that List reads without a
	// lock.
	keys sync.Map // V -> *indexKeys[K]
	// seq orders the keys a value's persistent Map holds by when they were added, under the store's lock.
	seq uint64
	// cmp orders each value's keys, for an index from NewOrderedIndex, and is nil for one whose keys are unordered.
	cmp func(a, b K) int
}

// indexer is an Index of a store, whatever its value type, which the store keeps under its lock.
type indexer[K comparable, O, D, I any] interface {
	// updateLocked moves key to next's values, and appends to touched, unless it's nil, the Term of each value key moved
	// into or out of.
	updateLocked(key K, next *slot[O, D, I], touched *[]Term)
}

// NewIndex indexes s's entries by the values values returns of each, such as the pods by each Node they're bound to,
// so that List returns the entries that return a value. The store keeps it under its lock on every change of an entry:
// an entry that exists is indexed under each of its values, and one that stops existing leaves every value. NewIndex
// indexes the entries s holds before it returns. values runs under the store's lock, so it's pure, cheap and never
// blocks; it may return a value more than once.
func NewIndex[K comparable, O, D, I any, V comparable](s *Store[K, O, D, I], values func(K, Entry[O, D, I]) []V) *Index[K, O, D, I, V] {
	return newIndex(s.s, entryValues(values), nil, nil)
}

// NewIndexFrom is NewIndex of a Tile of s's entries: values sees only the tile, and runs only when an entry's tile
// isn't Equal to the one its values were last computed from, so that a write that leaves the tile, such as a Derive's
// write of the entry's Derived or a status patch, computes and allocates nothing for the index, as a DeriveFrom
// recomputes nothing. tile is a Tile of s, or NewIndexFrom panics. The index keeps each entry's tile, under the store's
// lock, until the entry stops existing.
func NewIndexFrom[K comparable, O, D, I any, T Equaler[T], V comparable](s *Store[K, O, D, I], tile *Tile[K, O, D, I, T], values func(K, T) []V) *Index[K, O, D, I, V] {
	if tile.store.s != s.s {
		panic("NewIndexFrom of a Tile of another store")
	}
	tiles := map[K]T{} // under the store's lock
	return newIndex(s.s, func(k K, e Entry[O, D, I]) ([]V, bool) {
		t := tile.fn(k, e)
		if prev, ok := tiles[k]; ok && prev.Equal(t) {
			return nil, false
		}
		tiles[k] = t
		return values(k, t), true
	}, func(k K) { delete(tiles, k) }, nil)
}

// NewOrderedIndex is NewIndex whose List returns each value's entries ordered by their keys, by cmp, such as a
// NodeClass's instance types by name: each write that moves a key into a value inserts it in order, which costs what
// NewIndex's append does, so a reader that wants the order doesn't sort on every read.
func NewOrderedIndex[K comparable, O, D, I any, V comparable](s *Store[K, O, D, I], values func(K, Entry[O, D, I]) []V, cmp func(a, b K) int) *Index[K, O, D, I, V] {
	return newIndex(s.s, entryValues(values), nil, cmp)
}

// entryValues is the values of an index of whole entries, which runs on every change of one.
func entryValues[K comparable, O, D, I any, V comparable](values func(K, Entry[O, D, I]) []V) func(K, Entry[O, D, I]) ([]V, bool) {
	return func(k K, e Entry[O, D, I]) ([]V, bool) { return values(k, e), true }
}

func newIndex[K comparable, O, D, I any, V comparable](c *core[K, O, D, I], values func(K, Entry[O, D, I]) ([]V, bool), forget func(K), cmp func(a, b K) int) *Index[K, O, D, I, V] {
	x := &Index[K, O, D, I, V]{s: c, values: values, forget: forget, of: map[K][]V{}, cmp: cmp}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slots.Range(func(k, v any) bool {
		x.updateLocked(k.(K), v.(*slot[O, D, I]), nil)
		return true
	})
	c.indexes = append(slices.Clip(c.indexes), x)
	return x
}

// List returns the entries that exist and that return v, in no particular order, or ordered by key for an index from
// NewOrderedIndex, such as the pods bound to a Node:
// matching a field is the index's List, where the client's would take client.MatchingFields. It reads v's keys without
// a lock, then Gets each, so it skips a key whose entry has since gone, and each entry is from one moment, as
// Reader.List's are; an entry that changed since the keys were read may no longer return v, so a reader re-checks it.
// It takes the options listOptionsOf parses, and copies each entry as Reader.List does.
func (x *Index[K, O, D, I, V]) List(v V, opts ...client.ListOption) iter.Seq2[K, Entry[O, D, I]] {
	o := listOptionsOf[O](opts)
	keys, _ := x.keys.Load(v)
	ks, _ := keys.(*indexKeys[K])
	r := Reader[K, O, D, I]{x.s}
	return func(yield func(K, Entry[O, D, I]) bool) {
		for k := range ks.list() {
			e, ok := r.get(k)
			if !ok || !o.matches(e.Object) {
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

// listOptions are the options a store's List takes.
type listOptions struct {
	// selector filters by the object's labels, nil for every object.
	selector labels.Selector
	// unsafeDisableDeepCopy is client.UnsafeDisableDeepCopy: the read returns the store's own objects.
	unsafeDisableDeepCopy bool
}

// listOptionsOf parses the options a Reader's List and an Index's List take: client.UnsafeDisableDeepCopy, and a label
// selector, client.MatchingLabels or client.MatchingLabelsSelector, which needs O to be a metav1.Object. Any other
// option panics, naming it, such as client.MatchingFields, which an Index's List serves, and client.InNamespace.
func listOptionsOf[O any](opts []client.ListOption) listOptions {
	var parsed client.ListOptions
	for _, opt := range opts {
		switch opt.(type) {
		case client.MatchingLabels, client.MatchingLabelsSelector, client.UnsafeDisableDeepCopyOption:
			opt.ApplyToList(&parsed)
		case client.MatchingFields, client.MatchingFieldsSelector:
			panic(fmt.Sprintf("a store's List doesn't take a %T: match a field with an Index's List", opt))
		default:
			panic(fmt.Sprintf("a store's List doesn't take a %T", opt))
		}
	}
	o := listOptions{selector: parsed.LabelSelector, unsafeDisableDeepCopy: parsed.UnsafeDisableDeepCopy != nil && *parsed.UnsafeDisableDeepCopy}
	if o.selector != nil && !reflect.TypeFor[O]().Implements(reflect.TypeFor[metav1.Object]()) {
		panic(fmt.Sprintf("a label selector on a store of %s, which isn't a metav1.Object", reflect.TypeFor[O]()))
	}
	return o
}

// getOptionsOf parses the options a Reader's Get takes, client.UnsafeDisableDeepCopy, and returns whether it's set. Any
// other option panics, naming it. It reads the option's value rather than applying it to a client.GetOptions, which
// allocates, since a hot read such as a scrape's per-pod Node lookup takes it.
func getOptionsOf(opts []client.GetOption) (unsafeDisableDeepCopy bool) {
	for _, opt := range opts {
		o, ok := opt.(client.UnsafeDisableDeepCopyOption)
		if !ok {
			panic(fmt.Sprintf("a store's Get doesn't take a %T", opt))
		}
		unsafeDisableDeepCopy = bool(o)
	}
	return unsafeDisableDeepCopy
}

// matches returns whether obj is one the options select.
func (o listOptions) matches(obj any) bool {
	return o.selector == nil || o.selector.Matches(labels.Set(obj.(metav1.Object).GetLabels()))
}

// lookup returns v's keys.
func (x *Index[K, O, D, I, V]) lookup(v V) keySet[K] {
	keys, _ := x.keys.Load(v)
	if ks, ok := keys.(*indexKeys[K]); ok {
		return ks.set
	}
	return keySet[K]{}
}

// indexLocked moves key in each index to the values of next, the slot about to be stored under it from cur, and returns
// the Terms the move touched, for the store's selector Derives: none while it has none, and none of an index none of
// them registers on.
func (c *core[K, O, D, I]) indexLocked(key K, cur, next *slot[O, D, I]) []Term {
	if len(c.listeners) == 0 || len(c.watched) == 0 {
		for _, x := range c.indexes {
			x.updateLocked(key, next, nil)
		}
		return nil
	}
	var touched []Term
	if cur.exists != next.exists && c.watched[c] > 0 {
		touched = append(touched, Term{Index: c, Value: key})
	}
	for _, x := range c.indexes {
		if c.watched[x] > 0 {
			x.updateLocked(key, next, &touched)
		} else {
			x.updateLocked(key, next, nil)
		}
	}
	return touched
}

// updateLocked moves key from the values it's indexed under to next's: none if next's entry doesn't exist.
func (x *Index[K, O, D, I, V]) updateLocked(key K, next *slot[O, D, I], touched *[]Term) {
	var values []V
	switch {
	case next.exists:
		var moved bool
		if values, moved = x.values(key, next.entry); !moved {
			return
		}
	case x.forget != nil:
		x.forget(key)
	}
	prev := x.of[key]
	// prev holds each value once, so values that equal it do too, and a write that moves none, such as a status patch
	// of an entry of many values, costs their compare alone.
	if slices.Equal(prev, values) {
		return
	}
	values = unique(values)
	if slices.Equal(prev, values) {
		return
	}
	removed, added := diff(prev, values)
	for _, v := range removed {
		x.removeLocked(v, key)
	}
	for _, v := range added {
		x.addLocked(v, key)
	}
	if touched != nil && len(removed)+len(added) != 0 {
		*touched = append(*touched, Term{Index: x, Value: anyValue{}})
		for _, v := range removed {
			*touched = append(*touched, Term{Index: x, Value: v})
		}
		for _, v := range added {
			*touched = append(*touched, Term{Index: x, Value: v})
		}
	}
	if len(values) == 0 {
		delete(x.of, key)
	} else {
		x.of[key] = values
	}
}

func (x *Index[K, O, D, I, V]) addLocked(v V, key K) {
	x.keys.Store(v, &indexKeys[K]{set: x.lookup(v).with(key, x.cmp, &x.seq)})
}

func (x *Index[K, O, D, I, V]) removeLocked(v V, key K) {
	keys, held := x.lookup(v).without(key)
	switch {
	case !held:
	case keys.len() == 0:
		x.keys.Delete(v)
	default:
		x.keys.Store(v, &indexKeys[K]{set: keys})
	}
}

// linearMax is the most values unique and diff compare pairwise: beyond it, they compare through a set, so that an
// entry with many values, such as a NodeClaim naming every instance type it could launch as, costs O(values).
const linearMax = 16

// unique returns values without repeats, in their order, copying them only if they repeat, since they can be the
// entry's.
func unique[V comparable](values []V) []V {
	if len(values) > linearMax {
		seen := make(map[V]struct{}, len(values))
		for i, v := range values {
			if _, ok := seen[v]; !ok {
				seen[v] = struct{}{}
				continue
			}
			out := slices.Clone(values[:i])
			for _, v := range values[i+1:] {
				if _, ok := seen[v]; !ok {
					seen[v] = struct{}{}
					out = append(out, v)
				}
			}
			return out
		}
		return values
	}
	for i := 1; i < len(values); i++ {
		if slices.Contains(values[:i], values[i]) {
			out := slices.Clone(values[:i])
			for _, v := range values[i+1:] {
				if !slices.Contains(out, v) {
					out = append(out, v)
				}
			}
			return out
		}
	}
	return values
}

// diff returns the values of prev not in next, and those of next not in prev, each unique.
func diff[V comparable](prev, next []V) (removed, added []V) {
	if len(prev) <= linearMax && len(next) <= linearMax {
		for _, v := range prev {
			if !slices.Contains(next, v) {
				removed = append(removed, v)
			}
		}
		for _, v := range next {
			if !slices.Contains(prev, v) {
				added = append(added, v)
			}
		}
		return removed, added
	}
	in := make(map[V]bool, len(prev)+len(next)) // whether each value is in next
	for _, v := range next {
		in[v] = true
	}
	for _, v := range prev {
		if !in[v] {
			removed = append(removed, v)
		}
	}
	for _, v := range prev {
		in[v] = false
	}
	for _, v := range next {
		if in[v] {
			added = append(added, v)
		}
	}
	return removed, added
}
