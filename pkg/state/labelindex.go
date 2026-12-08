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
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
)

// LabelIndex holds a store's entries by their labels, for label selectors: the postings of each label key, and of each
// key=value, kept only for the label keys some selector references, and maintained on every write that relabels an
// entry. Make one with NewLabelIndex.
type LabelIndex[K comparable, O, D, I any] struct {
	s        *core[K, O, D, I]
	labelsOf func(K, Entry[O, D, I]) map[string]string
	// labels are each existing entry's labels, the entry's own, read-only, under the store's lock.
	labels map[K]map[string]string
	// watched counts the selector Terms referencing each label key, under the store's lock: only a watched key has
	// postings.
	watched map[string]int
	byKey   map[string]map[K]struct{}
	byPair  map[labelPair]map[K]struct{}
}

// labelKey is the Term value of the entries that have a label key, whatever its value. A write that adds, removes or
// changes the key's value touches it.
type labelKey string

// labelPair is the Term value of the entries whose label Key is Value.
type labelPair struct{ Key, Value string }

// everyEntry is the Term value of every entry, which an entry appearing or going touches.
type everyEntry struct{}

// NewLabelIndex indexes s's entries by the labels labelsOf returns of each, which it reads and never changes. labelsOf
// runs under the store's lock on every write, as an Index's values do.
func NewLabelIndex[K comparable, O, D, I any](s *Store[K, O, D, I], labelsOf func(K, Entry[O, D, I]) map[string]string) *LabelIndex[K, O, D, I] {
	x := &LabelIndex[K, O, D, I]{s: s.s, labelsOf: labelsOf, labels: map[K]map[string]string{}, watched: map[string]int{},
		byKey: map[string]map[K]struct{}{}, byPair: map[labelPair]map[K]struct{}{}}
	c := s.s
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slots.Range(func(k, v any) bool {
		x.updateLocked(k.(K), v.(*slot[O, D, I]), nil)
		return true
	})
	c.indexes = append(slices.Clip(c.indexes), x)
	return x
}

// LabelKeyTerm is the Term of the entries with label key, of any value.
func (x *LabelIndex[K, O, D, I]) LabelKeyTerm(key string) Term {
	return Term{Index: x, Value: labelKey(key)}
}

// LabelTerm is the Term of the entries whose label key is value.
func (x *LabelIndex[K, O, D, I]) LabelTerm(key, value string) Term {
	return Term{Index: x, Value: labelPair{Key: key, Value: value}}
}

// EveryTerm is the Term of every entry, which an entry appearing or going touches.
func (x *LabelIndex[K, O, D, I]) EveryTerm() Term { return Term{Index: x, Value: everyEntry{}} }

func (x *LabelIndex[K, O, D, I]) updateLocked(key K, next *slot[O, D, I], touched *[]Term) {
	prev, had := x.labels[key]
	var cur map[string]string
	if next.exists {
		cur = x.labelsOf(key, next.entry)
	}
	if had && next.exists && len(x.watched) == 0 {
		x.labels[key] = cur
		return
	}
	if touched != nil && had != next.exists {
		*touched = append(*touched, x.EveryTerm())
	}
	for k := range x.watched {
		pv, pok := prev[k]
		nv, nok := cur[k]
		if pok == nok && pv == nv {
			continue
		}
		if pok {
			x.removeLocked(k, pv, key, nok)
		}
		if nok {
			x.addLocked(k, nv, key)
		}
		if touched != nil {
			*touched = append(*touched, x.LabelKeyTerm(k))
			if pok {
				*touched = append(*touched, x.LabelTerm(k, pv))
			}
			if nok {
				*touched = append(*touched, x.LabelTerm(k, nv))
			}
		}
	}
	if next.exists {
		x.labels[key] = cur
	} else {
		delete(x.labels, key)
	}
}

func (x *LabelIndex[K, O, D, I]) addLocked(k, v string, key K) {
	keys, ok := x.byKey[k]
	if !ok {
		keys = map[K]struct{}{}
		x.byKey[k] = keys
	}
	keys[key] = struct{}{}
	p := labelPair{Key: k, Value: v}
	pairs, ok := x.byPair[p]
	if !ok {
		pairs = map[K]struct{}{}
		x.byPair[p] = pairs
	}
	pairs[key] = struct{}{}
}

// removeLocked drops key from k=v, and from k unless it keeps the key under another value.
func (x *LabelIndex[K, O, D, I]) removeLocked(k, v string, key K, keeps bool) {
	p := labelPair{Key: k, Value: v}
	if pairs := x.byPair[p]; pairs != nil {
		delete(pairs, key)
		if len(pairs) == 0 {
			delete(x.byPair, p)
		}
	}
	if keeps {
		return
	}
	if keys := x.byKey[k]; keys != nil {
		delete(keys, key)
		if len(keys) == 0 {
			delete(x.byKey, k)
		}
	}
}

// watchLocked counts a selector Term referencing value's label key, building the key's postings from every entry when
// it's first watched, and dropping them once no selector references it.
func (x *LabelIndex[K, O, D, I]) watchLocked(value any, delta int) {
	var k string
	switch v := value.(type) {
	case labelKey:
		k = string(v)
	case labelPair:
		k = v.Key
	default:
		return
	}
	n := x.watched[k] + delta
	switch {
	case n <= 0:
		delete(x.watched, k)
		if keys, ok := x.byKey[k]; ok {
			for key := range keys {
				x.removeLocked(k, x.labels[key][k], key, false)
			}
		}
	case n == delta:
		x.watched[k] = n
		for key, l := range x.labels {
			if v, ok := l[k]; ok {
				x.addLocked(k, v, key)
			}
		}
	default:
		x.watched[k] = n
	}
}

func (x *LabelIndex[K, O, D, I]) owner() any { return x.s }

func (x *LabelIndex[K, O, D, I]) postingsLocked(value any) iter.Seq[K] {
	switch v := value.(type) {
	case labelKey:
		return maps.Keys(x.byKey[string(v)])
	case labelPair:
		return maps.Keys(x.byPair[v])
	default:
		return maps.Keys(x.labels)
	}
}

func (x *LabelIndex[K, O, D, I]) countLocked(value any) int {
	switch v := value.(type) {
	case labelKey:
		return len(x.byKey[string(v)])
	case labelPair:
		return len(x.byPair[v])
	default:
		return len(x.labels)
	}
}

func (x *LabelIndex[K, O, D, I]) holdsLocked(value any, key K) bool {
	l, ok := x.labels[key]
	switch v := value.(type) {
	case labelKey:
		_, has := l[string(v)]
		return has
	case labelPair:
		value, has := l[v.Key]
		return has && value == v.Value
	default:
		return ok
	}
}

// LabelFilter is a label selector's post-filter, for what labels can't say, such as whether a DaemonSet tolerates a
// Node's taints: Matches reads one entry, Terms are the index Terms whose change can change it, and Equal compares it
// with another, so that a selector of an equal filter resolves nothing anew.
type LabelFilter[K comparable, O, D, I any, F any] interface {
	Equaler[F]
	Matches(K, Entry[O, D, I]) bool
	Terms() []Term
}

// Unfiltered is the LabelFilter that keeps every entry.
type Unfiltered[K comparable, O, D, I any] struct{}

func (Unfiltered[K, O, D, I]) Equal(Unfiltered[K, O, D, I]) bool { return true }
func (Unfiltered[K, O, D, I]) Matches(K, Entry[O, D, I]) bool    { return true }
func (Unfiltered[K, O, D, I]) Terms() []Term                     { return nil }

// labelSelector is the selector of the entries whose labels match any of selectors, and that filter keeps.
type labelSelector[K comparable, O, D, I any, F LabelFilter[K, O, D, I, F]] struct {
	idx    *LabelIndex[K, O, D, I]
	filter F
	alts   []labelAlt
}

// labelAlt is one ORed alternative of a label selector: its requirements, ANDed, and their selector's String, which
// Equal compares.
type labelAlt struct {
	requirements labels.Requirements
	selector     labels.Selector
	text         string
}

// MatchingLabels is the selector of the entries of idx's store whose labels match any of selectors, ORed, and that
// filter keeps. It resolves through idx's postings: the narrowest In or Exists requirement of each alternative, or every
// entry for one with none, post-filtered by the alternative's own Matches, which applies NotIn and DoesNotExist, and by
// filter. It registers each In value's key=value Term, each other requirement's key Term, the Term of every entry for an
// alternative that an entry without its keys may match, and filter's Terms. It's a KeyMatcher: a write re-checks the
// entry it wrote alone. No selectors selects nothing; labels.Everything() selects every entry.
func MatchingLabels[K comparable, O, D, I any, F LabelFilter[K, O, D, I, F]](idx *LabelIndex[K, O, D, I], filter F, selectors ...labels.Selector) GenericSelector[K] {
	alts := make([]labelAlt, 0, len(selectors))
	for _, s := range selectors {
		reqs, _ := s.Requirements()
		alts = append(alts, labelAlt{requirements: reqs, selector: s, text: s.String()})
	}
	return labelSelector[K, O, D, I, F]{idx: idx, filter: filter, alts: alts}
}

// narrowing returns the Terms whose postings hold every entry r can match, and false for a requirement any entry
// lacking its key may match.
func (s labelSelector[K, O, D, I, F]) narrowing(r labels.Requirement) ([]Term, bool) {
	switch r.Operator() {
	case selection.In, selection.Equals, selection.DoubleEquals:
		terms := make([]Term, 0, r.Values().Len())
		for _, v := range r.Values().UnsortedList() {
			terms = append(terms, s.idx.LabelTerm(r.Key(), v))
		}
		return terms, true
	case selection.Exists, selection.GreaterThan, selection.LessThan:
		return []Term{s.idx.LabelKeyTerm(r.Key())}, true
	}
	return nil, false
}

func (s labelSelector[K, O, D, I, F]) Resolve(l Lookup[K]) iter.Seq[K] {
	return func(yield func(K) bool) {
		for _, alt := range s.alts {
			candidates := []Term{s.idx.EveryTerm()}
			count := l.Count(candidates[0])
			for _, r := range alt.requirements {
				terms, ok := s.narrowing(r)
				if !ok {
					continue
				}
				n := 0
				for _, t := range terms {
					n += l.Count(t)
				}
				if n < count {
					candidates, count = terms, n
				}
			}
			for _, t := range candidates {
				for k := range l.Keys(t) {
					if s.matches(k, alt) && !yield(k) {
						return
					}
				}
			}
		}
	}
}

// matches returns whether key's entry exists, alt matches its labels and the filter keeps it.
func (s labelSelector[K, O, D, I, F]) matches(key K, alt labelAlt) bool {
	l, ok := s.idx.labels[key]
	if !ok || !alt.selector.Matches(labels.Set(l)) {
		return false
	}
	sl, _ := s.idx.s.load(key)
	return s.filter.Matches(key, sl.entry)
}

func (s labelSelector[K, O, D, I, F]) Matches(_ Lookup[K], key K) bool {
	for _, alt := range s.alts {
		if s.matches(key, alt) {
			return true
		}
	}
	return false
}

func (s labelSelector[K, O, D, I, F]) Terms() []Term {
	var terms []Term
	add := func(t Term) {
		if !slices.Contains(terms, t) {
			terms = append(terms, t)
		}
	}
	for _, alt := range s.alts {
		present := false
		for _, r := range alt.requirements {
			switch r.Operator() {
			case selection.In, selection.Equals, selection.DoubleEquals:
				present = true
				for _, v := range r.Values().UnsortedList() {
					add(s.idx.LabelTerm(r.Key(), v))
				}
			case selection.Exists, selection.GreaterThan, selection.LessThan:
				present = true
				add(s.idx.LabelKeyTerm(r.Key()))
			default:
				add(s.idx.LabelKeyTerm(r.Key()))
			}
		}
		if !present {
			add(s.idx.EveryTerm())
		}
	}
	for _, t := range s.filter.Terms() {
		add(t)
	}
	return terms
}

func (s labelSelector[K, O, D, I, F]) Equal(o GenericSelector[K]) bool {
	other, ok := o.(labelSelector[K, O, D, I, F])
	return ok && other.idx == s.idx && slices.EqualFunc(other.alts, s.alts, func(a, b labelAlt) bool { return a.text == b.text }) &&
		other.filter.Equal(s.filter)
}
