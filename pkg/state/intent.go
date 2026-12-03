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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Intended is one intent's value in an entry's Intent fields, and when it lapses.
type Intended[V any] struct {
	Value V
	// Until is when the value lapses, or zero for a value that holds until it's written again. The store zeroes the
	// value once its clock passes Until; a reader reads it with At, which reads it as lapsed from Until on, however
	// late the store zeroes it.
	Until time.Time
}

// At returns the value at now, and whether it holds then.
func (i Intended[V]) At(now time.Time) (V, bool) {
	if !i.Until.IsZero() && !now.Before(i.Until) {
		var zero V
		return zero, false
	}
	return i.Value, true
}

// Intent is the typed handle of one intent: a field of the Intent of a store's entries. Its holder is the intent's
// only writer, so pkg/cluster hands each handle to its one writer, as the deletion mark to disruption. An intent drops
// with its entry: a write to an entry that doesn't exist does nothing.
//
// It has Get and Update, and Update is its only write, mirroring controller-runtime's client.Update with the optimistic
// lock on: Get the entry, change the field of e.Intent, and Update(key, &e), which commits only if the entry's
// underived data the write is conditioned on hasn't changed since the Get, and returns a Conflict error otherwise.
// Clearing the field is writing its zero value. A value lapses at the Until it's written with: the store zeroes it on
// its clock.
//
// Update conflicts exactly when, since the entry was read:
//
//   - its object changed: in an object store, a new UID or resourceVersion, but not the informer's copy of the
//     version the overlay held; in a fed store, a new object; or the object went and came back;
//   - or the handle's own field changed: another Update that changed it, or its value lapsing.
//
// A Derived change never conflicts, nor does a write to another intent field of the entry. Each entry carries the
// version of its object and of each intent field, which every copy of it keeps, and Update compares the two it's
// conditioned on with the store's under the store's lock.
type Intent[K comparable, O, D, I, V any] struct {
	store *Store[K, O, D, I]
	field func(*I) *Intended[V]
	// id is the handle's index among the store's intent handles, which its field's version is kept under.
	id int
	// copyValue deep-copies a value of the field, or is nil for one assignment copies.
	copyValue func(Intended[V]) Intended[V]
	// resource and name are what an error Update returns names, and conflicted is called on each conflict.
	resource   schema.GroupResource
	name       string
	conflicted func()
}

// NewIntent returns the handle of the intent in the field of the entries' Intent that field points to.
func NewIntent[K comparable, O, D, I, V any](store *Store[K, O, D, I], field func(*I) *Intended[V]) *Intent[K, O, D, I, V] {
	c := store.s
	c.mu.Lock()
	id := len(c.intentFields)
	c.intentFields = append(c.intentFields, intentField[I]{
		until: func(i *I) time.Time { return field(i).Until },
		clear: func(i *I) { *field(i) = Intended[V]{} },
	})
	c.mu.Unlock()
	return &Intent[K, O, D, I, V]{store: store, field: field, id: id, copyValue: copierOf[Intended[V]](), resource: schema.GroupResource{Resource: "entries"}, name: "intent"}
}

// Named names the handle for the errors Update returns: a Conflict or a NotFound names resource and the key, and a
// Conflict the intent by name. Update calls conflicted, if it isn't nil, on each conflict it returns, such as to count
// it. Call it before the handle is shared.
func (h *Intent[K, O, D, I, V]) Named(resource schema.GroupResource, name string, conflicted func()) *Intent[K, O, D, I, V] {
	h.resource, h.name, h.conflicted = resource, name, conflicted
	return h
}

// Update writes the handle's field of e.Intent to key's entry, if neither the entry's object nor that field changed
// since e was read, and returns a Conflict error, for which apierrors.IsConflict is true, if one did, or a NotFound
// error if the entry doesn't exist. It writes only the handle's field, as Status().Update writes only an object's
// status: the rest of e is ignored. Writing the zero value clears the field. The value lapses at its Until, or holds
// until it's written again with a zero Until. On success it writes the committed entry back into e: its Derived, its
// Intent, as a deep copy, and its version, so that the caller sees the write and can Update again from it. e's object
// is left as it is: the object is at the version e was read at, or Update would have conflicted.
//
// e is read with a Get or a List that copies: one read with client.UnsafeDisableDeepCopy shares the store's own
// Intent, which a change before the Update would write behind the store's back. storelint reports it.
func (h *Intent[K, O, D, I, V]) Update(key K, e *Entry[O, D, I]) error {
	c := h.store.s
	c.mu.Lock()
	cur, _ := c.load(key)
	if !cur.exists {
		c.unlock()
		return apierrors.NewNotFound(h.resource, fmt.Sprint(key))
	}
	if cur.entry.version.object != e.version.object || cur.entry.version.intent(h.id) != e.version.intent(h.id) {
		c.unlock()
		if h.conflicted != nil {
			h.conflicted()
		}
		return apierrors.NewConflict(h.resource, fmt.Sprint(key), fmt.Errorf("the object or its %s intent changed since the entry was read", h.name))
	}
	next := *h.field(&e.Intent)
	if h.copyValue != nil {
		next = h.copyValue(next)
	}
	c.intentLocked(key, h.id, func(i I) I { *h.field(&i) = next; return i })
	committed, _ := c.load(key)
	c.unlock()
	e.Derived, e.Intent, e.version = committed.entry.Derived, committed.entry.Intent, committed.entry.version
	if c.copyIntent != nil {
		e.Intent = c.copyIntent(e.Intent)
	}
	return nil
}

// Get returns a copy of key's value, the zero value if it's unset, and false if the entry doesn't exist or the value
// lapsed on the store's clock.
func (h *Intent[K, O, D, I, V]) Get(key K) (V, bool) {
	e, ok := h.store.get(key)
	if !ok {
		var zero V
		return zero, false
	}
	i := *h.field(&e.Intent)
	if h.copyValue != nil {
		i = h.copyValue(i)
	}
	return i.At(h.store.s.clock.Now())
}
