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
	"sync"
)

// A field's slot is its index among the Derived fields of its type: what its version is kept at. Slots are per type,
// not per store, so a Field names its field in every store of the type, and a generated handle can supply its slot
// directly. Until one does, a field takes the next slot of its type the first time a Derivation or a FieldOf names it,
// told apart from the type's other fields by the address its field func returns within one probe value of the type.
var (
	slotsMu sync.Mutex
	// slots are the fields of each Derived type that have a slot, by the type's nil pointer.
	slots = map[any]*typeSlots{}
)

// typeSlots are the fields of one Derived type that have taken a slot: the probe value of the type, and the address
// within it of each field, at its slot.
type typeSlots struct {
	probe  any
	fields []any // bounded: one per Derived field of the type
}

// slotOf returns the slot of the field field picks out of a D, assigning it the next one the first time.
func slotOf[D, F any](field func(*D) *F) int {
	slotsMu.Lock()
	defer slotsMu.Unlock()
	t := typeSlotsLocked[D]()
	at := any(field(t.probe.(*D)))
	if i := slices.Index(t.fields, at); i >= 0 {
		return i
	}
	t.fields = append(t.fields, at)
	return len(t.fields) - 1
}

// typeSlotsLocked returns D's fields with a slot, under slotsMu.
func typeSlotsLocked[D any]() *typeSlots {
	t, ok := slots[(*D)(nil)]
	if !ok {
		t = &typeSlots{probe: new(D)}
		slots[(*D)(nil)] = t
	}
	return t
}

// fieldVersions are an entry's Derived field versions, by slot: a slot past its end, or at 0, is a field no commit has
// changed. A stored one is never modified, so that an entry holds its versions as it holds its Derived, shared and
// unchanging, and two entries whose versions are one slice have every field at the same version.
type fieldVersions []uint64 // bounded: one per Derived field of the type

// of returns the version of the field at slot.
func (v fieldVersions) of(slot int) uint64 {
	if slot < len(v) {
		return v[slot]
	}
	return 0
}

// with returns v with the field at slot at version, in a new slice.
func (v fieldVersions) with(slot int, version uint64) fieldVersions {
	next := make(fieldVersions, max(len(v), slot+1))
	copy(next, v)
	next[slot] = version
	return next
}

// same returns whether v and o are one set of versions: one slice, or both empty. Versions only change in a new slice,
// so entries whose versions are the same hold every Derived field at the same version.
func (v fieldVersions) same(o fieldVersions) bool {
	return len(v) == len(o) && (len(v) == 0 || &v[0] == &o[0])
}

// derivedField is one field of a store's Derived fields that some Derivation writes, registered with the store once,
// however many Derivations write it: what a commit that writes the field compares and versions.
type derivedField[D any] struct {
	slot int
	// changed returns whether the field differs in b from a: by == for a comparable field holding no interface, and
	// always otherwise, a false unequal costing only a version.
	changed func(a, b *D) bool
}

// newDerivedField returns the derivedField of the field field picks out of a D.
func newDerivedField[D, F any](field func(*D) *F) *derivedField[D] {
	f := &derivedField[D]{slot: slotOf(field), changed: func(*D, *D) bool { return true }}
	if comparableValue(reflect.TypeFor[F]()) {
		// Comparing two F's as any boxes neither: neither escapes.
		f.changed = func(a, b *D) bool { return any(*field(a)) != any(*field(b)) }
	}
	return f
}

// comparableValue returns whether == compares two values of t without panicking: t is comparable and holds no
// interface, whose dynamic value may not be. It runs once per field, as a Derivation of it registers.
func comparableValue(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface:
		return false
	case reflect.Array:
		return comparableValue(t.Elem())
	case reflect.Struct:
		for f := range t.Fields() {
			if !comparableValue(f.Type) {
				return false
			}
		}
		return true
	}
	return t.Comparable()
}

// fieldLocked returns the store's registered field of f's slot, registering f if none is: every Derivation of one
// field versions it as one.
func (c *core[K, O, D]) fieldLocked(f *derivedField[D]) *derivedField[D] {
	for _, g := range c.fields {
		if g.slot == f.slot {
			return g
		}
	}
	c.fields = append(c.fields, f)
	return f
}

// versionLocked returns next's versions with f at a new version if the write changed it from cur's: the store's
// versions only grow, so a field's version never repeats, even across the entry's going and coming back.
func (c *core[K, O, D]) versionLocked(f *derivedField[D], cur, next *Entry[O, D]) fieldVersions {
	if !f.changed(&cur.Derived, &next.Derived) {
		return next.versions
	}
	c.version++
	return next.versions.with(f.slot, c.version)
}

// Field is a handle on one field of a Derived type: its slot, its name and its address in a D. Make one with FieldAt,
// as a generated handle does, or FieldOf from the field func a Derivation of it takes.
type Field[D, F any] struct {
	slot int
	name string
	ptr  func(*D) *F
}

// FieldAt returns the Field of the field ptr picks out of a D, named name, at slot. It panics if the field has another
// slot, or slot another field.
func FieldAt[D, F any](slot int, name string, ptr func(*D) *F) Field[D, F] {
	slotsMu.Lock()
	defer slotsMu.Unlock()
	t := typeSlotsLocked[D]()
	at := any(ptr(t.probe.(*D)))
	if i := slices.Index(t.fields, at); i >= 0 && i != slot {
		panic(fmt.Sprintf("field %s of %s is at slot %d, not %d", name, reflect.TypeFor[D](), i, slot))
	}
	if slot >= len(t.fields) {
		t.fields = append(t.fields, make([]any, slot+1-len(t.fields))...)
	}
	if t.fields[slot] != nil && t.fields[slot] != at {
		panic(fmt.Sprintf("slot %d of %s is another field than %s", slot, reflect.TypeFor[D](), name))
	}
	t.fields[slot] = at
	return Field[D, F]{slot: slot, name: name, ptr: ptr}
}

// FieldOf returns the Field that field picks out of a D, as a Derivation's field func does: func(d *D) *F { return &d.F
// }, at the slot the field has, or the next one of its type. Its Name is empty.
func FieldOf[D, F any](field func(*D) *F) Field[D, F] {
	return Field[D, F]{slot: slotOf(field), ptr: field}
}

// Slot returns the field's slot: its index among its type's fields, at which an entry keeps its version.
func (f Field[D, F]) Slot() int { return f.slot }

// Name returns the field's name, empty for one from FieldOf.
func (f Field[D, F]) Name() string { return f.name }

// Get returns the field's value in d.
func (f Field[D, F]) Get(d *D) F { return *f.ptr(d) }

// VersionedOf returns f in e with its version.
func VersionedOf[O, D, F any](f Field[D, F], e Entry[O, D]) Versioned[F] {
	return Versioned[F]{Version: e.versions.of(f.slot), Value: *f.ptr(&e.Derived)}
}

// VersionOf returns the version of f in e: it moves on every commit that changes f to a value that isn't == to the one
// before, for a comparable field, and on every commit that writes f otherwise, whoever wrote it: a Derivation's
// contribution, a Reserve, a Set or a Release. A commit whose contribution is Equal to the one before writes nothing,
// so it moves nothing. A field no commit has changed is at version 0, and a field's version never repeats within its
// store, nor moves with writes of the entry's object or its other fields. It doesn't allocate.
func VersionOf[O, D, F any](e Entry[O, D], f Field[D, F]) uint64 { return e.versions.of(f.slot) }

// Versioned is a field read with its version, compared by version alone, for a Tile that reads a Derived field:
//
//	state.Versioned[int]{Version: state.VersionOf(e, drifted), Value: e.Derived.Drifted}
//
// so that a Tile of it moves exactly when the field's version does, without comparing the field.
type Versioned[F any] struct {
	Version uint64
	Value   F
}

// Equal reports whether the versions are the same.
func (v Versioned[F]) Equal(o Versioned[F]) bool { return v.Version == o.Version }

// Version returns the version of the field the Derivation writes in e, as VersionOf does: what a writer that reads the
// field passes to SetAt.
func (d *Derivation[K1, K2, O2, D2, C]) Version(e Entry[O2, D2]) uint64 {
	return e.versions.of(d.field.slot)
}
