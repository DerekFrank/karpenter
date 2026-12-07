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
	"reflect"
	"slices"
)

// Projection is what a DeriveFrom's contribution reads of a source entry, and of the dep entries it reads: everything
// the contribution and the key read, and nothing else. Equal reports whether two projections would contribute the
// same, so that a change of the entry or of a dep it reads that leaves the projection equal recomputes nothing. A
// false equal loses an update; a false unequal costs a recompute and a comparison of the contributions. It runs under
// the target store's lock, so it's pure and cheap and never blocks.
type Projection[P any] interface {
	Equal(P) bool
}

// KeysOf is a DeriveFrom's key, of the projection: the one key in to that a source contributes to, the zero key for
// none, or the set of keys it contributes to, each once, empty for none, as Keys is a Derive's.
type KeysOf[K1 comparable, P any, K2 comparable] interface {
	func(K1, P) K2 | func(K1, P) []K2
}

// Deps is what a DeriveFrom's project reads the entries of the stores the DeriveFrom Reads or Affects through, with
// Dep. It's the source entry project is given, and is only good for the call it's given to.
type Deps[K1 comparable, O1, D1, I1 any] struct {
	key   K1
	entry Entry[O1, D1, I1]
	deps  []DeriveOption
}

// Dep returns dep's entry under key, as a read with client.UnsafeDisableDeepCopy does, the store's own, which project
// only reads, and whether it exists. dep is a store the DeriveFrom Reads with an of that returns key for the source
// entry deps holds, or one it Affects, any of whose keys project may read: a dep change recomputes only the sources
// that declare they read it, so Dep panics on any other read, naming the source, the dep and the key, rather than
// read a dep whose change would leave the contribution stale.
func Dep[K1 comparable, O1, D1, I1 any, K3 comparable, O3, D3, I3 any](deps Deps[K1, O1, D1, I1], dep Reader[K3, O3, D3, I3], key K3) (Entry[O3, D3, I3], bool) {
	for _, o := range deps.deps {
		switch r := o.(type) {
		case reads[K1, O1, D1, I1, K3, O3, D3, I3]:
			if r.dep.s == dep.s && slices.Contains(r.of(deps.key, deps.entry), key) {
				return dep.get(key)
			}
		case affects[K1, K3, O3, D3, I3]:
			if r.dep.s == dep.s {
				return dep.get(key)
			}
		}
	}
	panic(fmt.Sprintf("the projection of %v read %v of a store of %s, which neither a Reads of the store returns for it nor an Affects of the store names",
		deps.key, key, reflect.TypeFor[O3]()))
}

// ObjectOf is the projection of a source entry to its object, which ProjectObject returns. It compares objects by
// identity, as FromObject does, so a pointer to an API object projects anew on each version the store applies, and a
// change of the entry's Derived or Intent, or a recompute a Reads of another Derive triggers, projects the same.
type ObjectOf[O comparable] struct{ Object O }

// Equal reports whether o and other project the same object.
func (o ObjectOf[O]) Equal(other ObjectOf[O]) bool { return o.Object == other.Object }

// ProjectObject is the projection of a DeriveFrom whose key and contribution read only the source's object: the
// projection FromObject is, as DeriveFrom(from, to, key, ProjectObject, contribution, field).
func ProjectObject[K1 comparable, O1 comparable, D1, I1 any](_ K1, e Entry[O1, D1, I1], _ Deps[K1, O1, D1, I1]) ObjectOf[O1] {
	return ObjectOf[O1]{Object: e.Object}
}

// DeriveFrom keeps one field of the Derived fields of to's entries up to date from a projection of from's entries, as
// Derive does from the entries themselves. project(key, entry, deps) picks out of a source entry, and of the dep
// entries it reads through Dep, everything its key and contribution read, a P; key(key, p) returns the keys in to it
// contributes to, as a Derive's key does; and contribution(key, p) is its contribution there. Neither key nor
// contribution sees the entry: they read only what P holds. field is a Derive's.
//
// Each change of a source entry re-runs project, and only a P unequal to the one its committed contribution was
// computed from, by P's Equal, recomputes key and contribution and commits them, dispatched to the contribution's
// Update as Derive does; an equal one commits nothing and notifies no one. A source that holds a hold Reserve granted
// commits on every change, so the hold ends when its object goes. So a source whose entry changes in what its
// contribution doesn't read, such as a pod's status for a contribution of its requests, or whose dep changes in what
// the projection leaves out, costs a projection and a comparison under the target's lock, and no contribution.
//
// With Reads(dep, of), project reads dep's entries under the keys of returns of the source entry, through Dep, and
// folds what it reads of them into P: a change of dep's entry under a key re-runs project for each source of returns
// the key for, which recomputes and commits only those whose P changed. With Affects(dep, affected), project reads any
// of dep's entries through Dep, and the change re-runs project for the sources affected returns. Dep panics on a read
// of any other store or key, since its change would recompute nothing. A recompute that read a dep before it changed is
// refused at commit, as a Derive's is.
//
// FromObject is accepted: it skips a change of the source entry that leaves its object as it was without projecting
// it, so project reads only the object and its deps. With Reads or Affects, which change the dep and leave the
// object as it was, it skips nothing, and P's comparison does the work. ProjectObject is the projection to the object,
// for a DeriveFrom that reads the object alone: P's comparison then stops every change that leaves the object as it
// was, as FromObject does.
//
// project, key and contribution are pure and cheap and never block or do I/O, as a Derive's key and value are.
// The Derivation is a Derive's: Reserve, ReserveEach, NewEarmark, Remove and Close treat it as they do one, a hold's
// value being a contribution, a C.
func DeriveFrom[K1, K2 comparable, O1, D1, I1, O2, D2, I2, F any, P Projection[P], C Contribution[F, C], KS KeysOf[K1, P, K2]](
	from Reader[K1, O1, D1, I1], to *Store[K2, O2, D2, I2], key KS, project func(K1, Entry[O1, D1, I1], Deps[K1, O1, D1, I1]) P,
	contribution func(K1, P) C, field func(*D2) *F, opts ...DeriveOption) *Derivation[K1, K2, O2, D2, I2, C] {
	cfg := deriveConfigOf[K1, O1, D1, I1](opts)
	var unchanged func(Change[K1, O1, D1, I1]) bool
	if cfg.fromObject && len(cfg.follows)+len(cfg.affected) == 0 {
		unchanged = sameObject[K1, O1, D1, I1]
	}
	cfg.checkFromObject()
	d := newDerivation[K1, K2, O1, D1, I1, O2, D2, I2, F, C](from, to, field, cfg)
	src := from.s
	keyOf, set := recordKeys[K1, P, K2, C](any(key))
	d.set = set
	// projected is the projection each source's committed record was computed from, under to's lock.
	projected := map[K1]P{}
	d.applyFrom = func(k K1) {
		for {
			v, _ := src.slots.Load(k)
			sl, _ := v.(*slot[O1, D1, I1])
			exists := sl != nil && sl.exists
			var p P
			if exists {
				p = project(k, sl.entry, Deps[K1, O1, D1, I1]{key: k, entry: sl.entry, deps: cfg.deps})
			}
			if !d.projectionChanged(k, v, func() bool {
				prev, had := projected[k]
				return had != exists || exists && !p.Equal(prev)
			}) {
				return
			}
			next := record[K2, C]{set: set}
			contributes := false
			if exists {
				next = keyOf(k, p)
				if contributes = next.len() != 0; contributes {
					next.value = contribution(k, p)
				}
			}
			if d.commitWith(k, v, next, contributes, func() {
				if exists {
					projected[k] = p
				} else {
					delete(projected, k)
				}
			}) {
				return
			}
		}
	}
	startDerivation(d, from, cfg, unchanged)
	return d
}

// projectionChanged returns whether source k's projection from the slot read changed from the one its committed
// record was computed from, by changed, under to's lock, or k holds a hold, whose end a commit decides: only then does
// a DeriveFrom recompute and commit. It returns true for a read that's no longer current, whose commit is refused and
// recomputed, and false once the Derivation is removed.
func (d *Derivation[K1, K2, O2, D2, I2, C]) projectionChanged(k K1, read any, changed func() bool) bool {
	d.to.lock()
	defer d.to.unlock()
	if d.current(k) != read {
		return true
	}
	if d.removed {
		return false
	}
	return d.slots[k].held != nil || changed()
}
