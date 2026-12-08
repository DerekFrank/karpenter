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
	"slices"
)

// Term is one value of one index of a target store: Index is the index, an *Index, a *LabelIndex or a store's own map
// (KeyTerm), and Value a value it indexes entries under. A GenericSelector's Terms are those whose change can change
// what it resolves to.
type Term struct {
	Index any
	Value any
}

// anyValue is the Value of the Term of every value of an index: AnyTerm.
type anyValue struct{}

// GenericSelector is a source's reference to the entries of a target store: the keys it names now, resolved through
// the target store's indexes. A Derive whose key returns one contributes to each key it resolves to, and keeps that set
// current as the source changes its selector and as the target's entries change the index values it reads.
//
// Resolve, Terms and Equal are pure and cheap, never block and do no I/O: Resolve runs under the target store's lock.
type GenericSelector[K comparable] interface {
	// Resolve returns the keys of the target entries the selector names now, each once or more, read through l.
	Resolve(l Lookup[K]) iter.Seq[K]
	// Terms are the index terms a change of which, for some entry, can change what Resolve returns: a target write that
	// moves an entry into or out of one of them re-resolves the selector.
	Terms() []Term
	// Equal reports whether the other selector resolves as this one does, from any target state, so that a source change
	// that leaves it equal resolves nothing. A false equal loses a change; a false unequal costs a resolve.
	Equal(other GenericSelector[K]) bool
}

// KeyMatcher is a GenericSelector whose answer for one key reads only that key's entry and its index values, such as a
// label selector: Matches returns whether Resolve would return key. A target write re-checks only the key it wrote, in
// place of a whole Resolve, which a selector without it runs on every touch of one of its Terms. Matches agrees with
// Resolve, or the Derive's keys drift from Resolve's.
type KeyMatcher[K comparable] interface {
	Matches(l Lookup[K], key K) bool
}

// Lookup is a target store as a GenericSelector reads it, under the store's lock: the keys each index Term holds, and
// whether an entry exists.
type Lookup[K comparable] struct {
	c lookupCore[K]
}

// lookupCore is a store's core, of whatever object and fields, as a Lookup reads it.
type lookupCore[K comparable] interface {
	existsLocked(key K) bool
}

// postings is an index of a store, whatever its type, as a Lookup reads it under the store's lock.
type postings[K comparable] interface {
	// owner is the core of the store indexed.
	owner() any
	// postingsLocked returns the keys indexed under value.
	postingsLocked(value any) iter.Seq[K]
	// countLocked returns how many keys are indexed under value.
	countLocked(value any) int
	// holdsLocked returns whether key is indexed under value.
	holdsLocked(value any, key K) bool
}

// watcher is an index that keeps only the values some selector references, such as a LabelIndex: watchLocked adds delta
// to the selectors referencing value.
type watcher interface {
	watchLocked(value any, delta int)
}

// postingsOf returns t's index, checking that it indexes l's store.
func (l Lookup[K]) postingsOf(t Term) postings[K] {
	p, ok := t.Index.(postings[K])
	if !ok || p.owner() != any(l.c) {
		panic(fmt.Sprintf("a Term of %T, which isn't an index of the store a selector resolves through", t.Index))
	}
	return p
}

// Keys returns the keys of the entries t's index holds under t's value, in no particular order. A Term of the store's
// own map (KeyTerm) holds its key while the entry exists.
func (l Lookup[K]) Keys(t Term) iter.Seq[K] { return l.postingsOf(t).postingsLocked(t.Value) }

// Count returns how many keys Keys returns.
func (l Lookup[K]) Count(t Term) int { return l.postingsOf(t).countLocked(t.Value) }

// Holds returns whether t's index holds key under t's value.
func (l Lookup[K]) Holds(t Term, key K) bool { return l.postingsOf(t).holdsLocked(t.Value, key) }

// Exists returns whether key's entry exists.
func (l Lookup[K]) Exists(key K) bool { return l.c.existsLocked(key) }

func (c *core[K, O, D, I]) existsLocked(key K) bool {
	sl, _ := c.load(key)
	return sl.exists
}

// KeyTerm is the Term of the entry under key in store's own map, which holds key while the entry exists: a tier of a
// Tiered selector that names an entry by its key.
func KeyTerm[K comparable, O, D, I any](store Reader[K, O, D, I], key K) Term {
	return Term{Index: store.s, Value: key}
}

func (c *core[K, O, D, I]) owner() any { return c }

func (c *core[K, O, D, I]) postingsLocked(value any) iter.Seq[K] {
	key := value.(K)
	return func(yield func(K) bool) {
		if c.existsLocked(key) {
			yield(key)
		}
	}
}

func (c *core[K, O, D, I]) countLocked(value any) int {
	if c.existsLocked(value.(K)) {
		return 1
	}
	return 0
}

func (c *core[K, O, D, I]) holdsLocked(value any, key K) bool {
	return value.(K) == key && c.existsLocked(key)
}

// IndexTerm is the Term of v in idx.
func IndexTerm[K comparable, O, D, I any, V comparable](idx *Index[K, O, D, I, V], v V) Term {
	return Term{Index: idx, Value: v}
}

// AnyTerm is the Term of every value of idx: a write that moves an entry into or out of any of idx's values touches it,
// for a selector whose post-filter reads values it can't name, such as a Node's taints, any of which a DaemonSet may not
// tolerate.
func AnyTerm[K comparable, O, D, I any, V comparable](idx *Index[K, O, D, I, V]) Term {
	return Term{Index: idx, Value: anyValue{}}
}

func (x *Index[K, O, D, I, V]) owner() any { return x.s }

func (x *Index[K, O, D, I, V]) postingsLocked(value any) iter.Seq[K] {
	return x.lookup(value.(V)).all()
}

func (x *Index[K, O, D, I, V]) countLocked(value any) int { return x.lookup(value.(V)).len() }

// holdsLocked reads the value's keys rather than the key's values, which can be many, such as a NodeClaim's launch
// options, where a value's keys are a keySet.
func (x *Index[K, O, D, I, V]) holdsLocked(value any, key K) bool {
	return x.lookup(value.(V)).has(key)
}

// exact is the selector of one key.
type exact[K comparable] struct{ key K }

// Exact is the selector of key alone, the zero key naming nothing. It resolves through no index and registers no Term,
// so a target write never re-resolves it, and its contribution waits for an entry that doesn't exist yet, as a Derive's
// key does. A Derive's key func(K1, T) K2 is this selector's fast path.
func Exact[K comparable](key K) GenericSelector[K] { return exact[K]{key: key} }

func (e exact[K]) Resolve(Lookup[K]) iter.Seq[K] {
	return func(yield func(K) bool) {
		var zero K
		if e.key != zero {
			yield(e.key)
		}
	}
}

func (exact[K]) Terms() []Term { return nil }

func (e exact[K]) Equal(o GenericSelector[K]) bool {
	other, ok := o.(exact[K])
	return ok && other.key == e.key
}

// tiered is the selector of the first tier that holds a key.
type tiered[K comparable] struct{ tiers []Term }

// Tiered is the selector of the keys the first of tiers that holds any holds, such as a Node named by its providerID,
// else by its NodeClaim's UID, else by its name: each tier is a Term of an index of the target store, or a KeyTerm. It
// registers every tier, as a later tier appearing, or an earlier one going, changes which one wins. It resolves anew on
// every touch of a tier, O(tiers). A store whose entry identity is known by several names is aliasing, not a selector:
// it keys by one, and indexes the others.
func Tiered[K comparable](tiers ...Term) GenericSelector[K] { return tiered[K]{tiers: tiers} }

func (t tiered[K]) Resolve(l Lookup[K]) iter.Seq[K] {
	return func(yield func(K) bool) {
		for _, tier := range t.tiers {
			if l.Count(tier) == 0 {
				continue
			}
			for k := range l.Keys(tier) {
				if !yield(k) {
					return
				}
			}
			return
		}
	}
}

func (t tiered[K]) Terms() []Term { return t.tiers }

func (t tiered[K]) Equal(o GenericSelector[K]) bool {
	other, ok := o.(tiered[K])
	return ok && slices.Equal(other.tiers, t.tiers)
}

// containing is the selector of the entries an index holds under one value.
type containing[K comparable, O, D, I any, V comparable] struct {
	idx *Index[K, O, D, I, V]
	v   V
}

// Containing is the reverse lookup: the selector of the entries of idx's store whose values in idx include v, such as
// the pods whose mounted claims include a PVC, from the PVC's side. It registers v's Term, so a target entry that
// starts or stops returning v is re-checked alone.
func Containing[K comparable, O, D, I any, V comparable](idx *Index[K, O, D, I, V], v V) GenericSelector[K] {
	return containing[K, O, D, I, V]{idx: idx, v: v}
}

func (c containing[K, O, D, I, V]) Resolve(l Lookup[K]) iter.Seq[K] {
	return l.Keys(IndexTerm(c.idx, c.v))
}

func (c containing[K, O, D, I, V]) Matches(l Lookup[K], key K) bool {
	return l.Holds(IndexTerm(c.idx, c.v), key)
}

func (c containing[K, O, D, I, V]) Terms() []Term { return []Term{IndexTerm(c.idx, c.v)} }

// indexKeysLocked returns the keys idx holds under v, the keySet the index holds itself, which a record shares.
func (c containing[K, O, D, I, V]) indexKeysLocked(l Lookup[K]) keySet[K] {
	if c.idx.owner() != any(l.c) {
		panic(fmt.Sprintf("a Containing of %T, which isn't an index of the store a selector resolves through", c.idx))
	}
	return c.idx.lookup(c.v)
}

// indexedSelector is a selector that resolves to the keys one index holds under one value, as Containing does: its
// source's record shares the index's keySet, never changed once stored, rather than copying it, and a touch of one key
// takes the index's keySet as of the write, rather than moving the key in a copy of its own, so that a value many
// entries return, such as an instance type every NodeClaim in flight could launch as, is held once, by its index.
type indexedSelector[K comparable] interface {
	indexKeysLocked(l Lookup[K]) keySet[K]
}

func (c containing[K, O, D, I, V]) Equal(o GenericSelector[K]) bool {
	other, ok := o.(containing[K, O, D, I, V])
	return ok && other.idx == c.idx && other.v == c.v
}

// termListener is a Derivation keyed by selectors onto a store, which a write that moves an entry's index values tells,
// under the store's lock, once the entry is stored.
type termListener[K comparable] interface {
	touchedLocked(key K, terms []Term)
}

// watchTermLocked adds delta to the Terms of t's index some listener registers on.
func (c *core[K, O, D, I]) watchTermLocked(t Term, delta int) {
	if c.watched == nil {
		c.watched = map[any]int{}
	}
	if c.watched[t.Index] += delta; c.watched[t.Index] <= 0 {
		delete(c.watched, t.Index)
	}
}

// addListenerLocked has the store tell l of each write's touched Terms.
func (c *core[K, O, D, I]) addListenerLocked(l termListener[K]) {
	c.listeners = append(slices.Clip(c.listeners), l)
}

func (c *core[K, O, D, I]) removeListenerLocked(l termListener[K]) {
	c.listeners = slices.DeleteFunc(slices.Clone(c.listeners), func(o termListener[K]) bool { return o == l })
}

// selections is a selector Derive's state, under the target's lock: each contributing source's selector, and the sources
// registered on each Term.
type selections[K1, K2 comparable] struct {
	of     map[K1]GenericSelector[K2]
	byTerm map[Term]map[K1]struct{}
	// pos are each source's keys by their position in its real record's keys, which a touch of one key moves in place:
	// a record's keys are read only under the target's lock, so a selector of many entries, such as a DaemonSet's Nodes,
	// moves one key in O(1). A source of an indexedSelector has none: its record shares its index's keys.
	pos map[K1]map[K2]int
}

func newSelection[K1, K2 comparable]() *selections[K1, K2] {
	return &selections[K1, K2]{of: map[K1]GenericSelector[K2]{}, byTerm: map[Term]map[K1]struct{}{}, pos: map[K1]map[K2]int{}}
}

// placeLocked records the positions of source's keys, a record's keys as a commit set them, or drops them once source
// contributes nothing, or its record shares an index's keys.
func (s *selections[K1, K2]) placeLocked(source K1, keys keySet[K2], contributes bool) {
	if _, shared := s.of[source].(indexedSelector[K2]); !contributes || shared {
		delete(s.pos, source)
		return
	}
	pos := make(map[K2]int, len(keys.few))
	for i, k := range keys.few {
		pos[k] = i
	}
	s.pos[source] = pos
}

func (d *Derivation[K1, K2, O2, D2, I2, C]) lookup() Lookup[K2] { return Lookup[K2]{c: d.to} }

// resolveLocked returns the keys source's selector sel resolves to, registering source on sel's Terms in place of its
// old selector's. A selector Equal to the one source holds keeps the keys its record holds, which touches keep current.
func (d *Derivation[K1, K2, O2, D2, I2, C]) resolveLocked(source K1, sel GenericSelector[K2], s sourceSlot[K2, C]) keySet[K2] {
	if old, ok := d.selected.of[source]; ok && s.hasReal && old.Equal(sel) {
		return s.real.keys
	}
	d.unregisterLocked(source)
	d.selected.of[source] = sel
	for _, t := range sel.Terms() {
		sources, ok := d.selected.byTerm[t]
		if !ok {
			sources = map[K1]struct{}{}
			d.selected.byTerm[t] = sources
			d.to.watchTermLocked(t, 1)
			if w, ok := t.Index.(watcher); ok {
				w.watchLocked(t.Value, 1)
			}
		}
		sources[source] = struct{}{}
	}
	return d.resolveAllLocked(sel)
}

// resolveAllLocked returns every key sel resolves to, each once: the index's own keySet for an indexedSelector, and a
// slice for any other.
func (d *Derivation[K1, K2, O2, D2, I2, C]) resolveAllLocked(sel GenericSelector[K2]) keySet[K2] {
	var zero K2
	if is, ok := sel.(indexedSelector[K2]); ok {
		if keys := is.indexKeysLocked(d.lookup()); !keys.has(zero) {
			return keys
		}
	}
	keys := slices.DeleteFunc(slices.Collect(sel.Resolve(d.lookup())), func(k K2) bool { return k == zero })
	return sliceKeys(unique(keys))
}

// unregisterLocked drops source's selector and its registrations.
func (d *Derivation[K1, K2, O2, D2, I2, C]) unregisterLocked(source K1) {
	old, ok := d.selected.of[source]
	if !ok {
		return
	}
	delete(d.selected.of, source)
	for _, t := range old.Terms() {
		sources := d.selected.byTerm[t]
		delete(sources, source)
		if len(sources) == 0 {
			delete(d.selected.byTerm, t)
			d.to.watchTermLocked(t, -1)
			if w, ok := t.Index.(watcher); ok {
				w.watchLocked(t.Value, -1)
			}
		}
	}
}

// touchedLocked re-resolves each source registered on one of terms, which a write of key's entry touched, under the
// target's lock and in the same commit as the write: a KeyMatcher re-checks key alone, and any other selector resolves
// anew.
func (d *Derivation[K1, K2, O2, D2, I2, C]) touchedLocked(key K2, terms []Term) {
	if d.removed {
		return
	}
	// Each term's sources are a set, so only a source registered on more than one of terms can be seen twice.
	var seen map[K1]struct{}
	if len(terms) > 1 {
		seen = map[K1]struct{}{}
	}
	var sources []K1
	for _, t := range terms {
		for s := range d.selected.byTerm[t] {
			if seen != nil {
				if _, ok := seen[s]; ok {
					continue
				}
				seen[s] = struct{}{}
			}
			sources = append(sources, s)
		}
	}
	for _, s := range sources {
		d.reresolveLocked(s, key)
	}
}

// reresolveLocked re-resolves source after a write of key's entry, and moves its contribution, and its hold, to the keys
// it resolves to now.
func (d *Derivation[K1, K2, O2, D2, I2, C]) reresolveLocked(source K1, key K2) {
	sel, ok := d.selected.of[source]
	s := d.slots[source]
	if !ok || !s.hasReal {
		return
	}
	if m, ok := sel.(KeyMatcher[K2]); ok {
		in := m.Matches(d.lookup(), key)
		if s.held != nil {
			d.moveHoldLocked(&s, sliceKeys(withKey(s.held.record.keys.few, key, in)))
		}
		if _, ok := sel.(indexedSelector[K2]); ok {
			d.shareKeyLocked(&s, sel, key, in)
		} else {
			d.placeKeyLocked(source, &s, key, in)
		}
		d.storeSlotLocked(source, s)
		return
	}
	real := d.resolveAllLocked(sel)
	if s.held != nil {
		d.moveHoldLocked(&s, real)
	}
	if !sameKeys(s.real.keys, real) {
		prev := s.real
		s.real.keys = real
		if s.held == nil {
			d.moveLocked(prev, true, s.real, true)
		}
		d.selected.placeLocked(source, real, true)
	}
	d.storeSlotLocked(source, s)
}

// placeKeyLocked moves key into or out of source's real record, as in says, in place and in O(1), and its contribution
// with it unless a hold counts in its place.
func (d *Derivation[K1, K2, O2, D2, I2, C]) placeKeyLocked(source K1, s *sourceSlot[K2, C], key K2, in bool) {
	pos, ok := d.selected.pos[source]
	if !ok {
		pos = map[K2]int{}
		d.selected.pos[source] = pos
	}
	i, had := pos[key]
	if in == had {
		return
	}
	keys := s.real.keys.few
	if in {
		pos[key] = len(keys)
		s.real.keys = sliceKeys(append(keys, key))
		if s.held == nil {
			var zero C
			d.to.derivedLocked(key, func(f *D2) { d.update(f, s.real.value, zero) }, 1)
		}
		return
	}
	last := len(keys) - 1
	keys[i] = keys[last]
	pos[keys[i]] = i
	delete(pos, key)
	s.real.keys = sliceKeys(keys[:last])
	if s.held == nil {
		d.to.derivedLocked(key, func(f *D2) { d.remove(f, s.real.value) }, -1)
	}
}

// shareKeyLocked moves key into or out of source's real record, as in says, for an indexedSelector: the record takes the
// keys its index holds as of this write, which differ from those it held by key alone, as each write of the target
// touches the source, and its contribution moves at key unless a hold counts in its place. Keys that differ by more,
// which no write should leave, move the contribution through a diff of the two.
func (d *Derivation[K1, K2, O2, D2, I2, C]) shareKeyLocked(s *sourceSlot[K2, C], sel GenericSelector[K2], key K2, in bool) {
	prev := s.real
	next := d.resolveAllLocked(sel)
	s.real.keys = next
	had := prev.keys.has(key)
	moved := 0
	switch {
	case in && !had:
		moved = 1
	case !in && had:
		moved = -1
	}
	if s.held != nil {
		return
	}
	if next.len() != prev.keys.len()+moved || next.has(key) != in {
		d.moveLocked(prev, true, s.real, true)
		return
	}
	switch moved {
	case 1:
		var zero C
		d.to.derivedLocked(key, func(f *D2) { d.update(f, s.real.value, zero) }, 1)
	case -1:
		d.to.derivedLocked(key, func(f *D2) { d.remove(f, s.real.value) }, -1)
	}
}

// moveHoldLocked moves s's hold to keys, what its source's selector resolves to now, taking it out of the keys it leaves
// and putting it into those it joins: a hold applies to whatever its source's selector resolves to, not to the keys
// Reserve resolved. This is the one place a hold moves, and it isn't admitted again at its new keys, as the write that
// moves it, such as a relabel, isn't: whether it should be is still open.
func (d *Derivation[K1, K2, O2, D2, I2, C]) moveHoldLocked(s *sourceSlot[K2, C], keys keySet[K2]) {
	prev := s.held.record
	if !prev.set || sameKeys(prev.keys, keys) {
		return
	}
	next := prev
	// A hold's keys are a slice of their own, which never aliases its real record's, which a touch moves in place.
	next.keys = sliceKeys(slices.Clone(keys.slice()))
	d.moveLocked(prev, true, next, true)
	s.held.record = next
}

// withKey returns keys with key in it or not, as in says: keys itself if it already is, or a new slice.
func withKey[K comparable](keys []K, key K, in bool) []K {
	i := slices.Index(keys, key)
	switch {
	case in && i < 0:
		return append(slices.Clip(keys), key)
	case !in && i >= 0:
		return slices.Delete(slices.Clone(keys), i, i+1)
	}
	return keys
}

// sameKeys returns whether a and b hold the same keys, each once: at once for the same set.
func sameKeys[K comparable](a, b keySet[K]) bool {
	if a.len() != b.len() {
		return false
	}
	if a.len() == 0 || sameSet(a, b) {
		return true
	}
	removed, added := diffSets(a, b)
	return len(removed) == 0 && len(added) == 0
}

// heldKeysLocked returns the keys a hold Reserve makes for source holds at first: keys, as Reserve's caller resolved
// them, which admit checks. In a Derive keyed by selectors, a source that exists moves its hold to what its selector
// resolves to on its next commit or touch, and a source that doesn't exist yet, such as a NodeClaim about to be created,
// keeps keys until it appears, when its selector takes over. This is the one seam for the hold of a source not yet in
// its store, which no selector of its own resolves while it isn't.
func (d *Derivation[K1, K2, O2, D2, I2, C]) heldKeysLocked(_ K1, keys []K2) []K2 { return keys }
