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

package statetest

import (
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Objects is a state.Newest that a test fills in place of the overlay client's Source, for a store built without an
// API server: pkg/state's primitive specs, benchmarks, and the exceptions pkg/state/AGENTS.md's Testing section lists
// by spec text. Every other suite follows the overlay client's Source, and writes through the API server.
type Objects struct {
	mu          sync.RWMutex
	objects     map[types.NamespacedName]client.Object
	subscribers []*func(types.NamespacedName)
	unsynced    atomic.Bool
	// versions is the newest resourceVersion the Objects have held or assigned.
	versions uint64
	// stamped is the resourceVersion the Objects last assigned under each name.
	stamped map[types.NamespacedName]string
}

func NewObjects() *Objects {
	return &Objects{objects: map[types.NamespacedName]client.Object{}, stamped: map[types.NamespacedName]string{}}
}

// NewUnsyncedObjects returns Objects that report they haven't synced until SetSynced, as an informer before its first
// List.
func NewUnsyncedObjects() *Objects {
	o := NewObjects()
	o.unsynced.Store(true)
	return o
}

// SetSynced reports that the Objects have synced.
func (o *Objects) SetSynced() { o.unsynced.Store(false) }

// Put holds obj, unless it's an older version of the object held under its name, and notifies its key. An object with
// another UID replaces the one held. Put versions obj as the API server would: an object without a UID takes the UID
// of the object held under its name, or a new one, and one without a resourceVersion, or with the one Put last
// assigned under its name, takes the next resourceVersion, so it's newest.
func (o *Objects) Put(obj client.Object) {
	key := client.ObjectKeyFromObject(obj)
	o.mu.Lock()
	cur, ok := o.objects[key]
	o.versionLocked(key, obj, cur, ok)
	if ok && cur.GetUID() == obj.GetUID() && resourceVersion(obj) <= resourceVersion(cur) {
		o.mu.Unlock()
		return
	}
	o.objects[key] = obj
	subscribers := o.subscribers
	o.mu.Unlock()
	for _, fn := range subscribers {
		(*fn)(key)
	}
}

// Hold holds obj under its name without notifying, for a test of the versions a notification skips.
func (o *Objects) Hold(obj client.Object) {
	key := client.ObjectKeyFromObject(obj)
	o.mu.Lock()
	defer o.mu.Unlock()
	cur, ok := o.objects[key]
	o.versionLocked(key, obj, cur, ok)
	o.objects[key] = obj
}

// versionLocked gives obj a UID and a resourceVersion, as Put describes.
func (o *Objects) versionLocked(key types.NamespacedName, obj, cur client.Object, ok bool) {
	if obj.GetUID() == "" {
		uid := types.UID(uuid.NewUUID())
		if ok {
			uid = cur.GetUID()
		}
		obj.SetUID(uid)
	}
	if rv := obj.GetResourceVersion(); rv == "" || rv == o.stamped[key] {
		o.versions++
		obj.SetResourceVersion(strconv.FormatUint(o.versions, 10))
		o.stamped[key] = obj.GetResourceVersion()
		return
	}
	o.versions = max(o.versions, resourceVersion(obj))
}

// Drop drops the object under key without notifying, for a test that notifies separately.
func (o *Objects) Drop(key types.NamespacedName) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.objects, key)
}

// Notify notifies key, as a source does once a change of its object is visible.
func (o *Objects) Notify(key types.NamespacedName) {
	o.mu.RLock()
	subscribers := o.subscribers
	o.mu.RUnlock()
	for _, fn := range subscribers {
		(*fn)(key)
	}
}

// Remove drops the object under key, and notifies its key.
func (o *Objects) Remove(key types.NamespacedName) {
	o.mu.Lock()
	delete(o.objects, key)
	subscribers := o.subscribers
	o.mu.Unlock()
	for _, fn := range subscribers {
		(*fn)(key)
	}
}

func (o *Objects) Get(key types.NamespacedName) (client.Object, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	obj, ok := o.objects[key]
	return obj, ok
}

func (o *Objects) Keys() []types.NamespacedName {
	o.mu.RLock()
	defer o.mu.RUnlock()
	keys := make([]types.NamespacedName, 0, len(o.objects))
	for k := range o.objects {
		keys = append(keys, k)
	}
	return keys
}

func (o *Objects) Subscribe(fn func(types.NamespacedName)) func() {
	o.mu.Lock()
	defer o.mu.Unlock()
	sub := &fn
	o.subscribers = append(slices.Clip(o.subscribers), sub)
	return func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.subscribers = slices.DeleteFunc(slices.Clone(o.subscribers), func(other *func(types.NamespacedName)) bool { return other == sub })
	}
}

func (o *Objects) HasSynced() bool { return !o.unsynced.Load() }

func (o *Objects) Holds(key types.NamespacedName, uid types.UID) bool {
	obj, ok := o.Get(key)
	return ok && obj.GetUID() == uid
}

// Sources are the Objects of each kind, for a test that builds cluster state without an API server, which reads each
// kind's newest versions from For.
type Sources struct {
	mu       sync.Mutex
	objects  map[reflect.Type]*Objects
	unsynced bool
}

func NewSources() *Sources { return &Sources{objects: map[reflect.Type]*Objects{}} }

// NewUnsyncedSources returns Sources whose Objects report they haven't synced until SetSynced.
func NewUnsyncedSources() *Sources {
	return &Sources{objects: map[reflect.Type]*Objects{}, unsynced: true}
}

// SetSynced reports that the Objects of every kind have synced.
func (s *Sources) SetSynced() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unsynced = false
	for _, o := range s.objects {
		o.SetSynced()
	}
}

// For returns the Objects of obj's kind, which it makes on first use.
func (s *Sources) For(obj client.Object) *Objects {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[reflect.TypeOf(obj)]
	if !ok {
		o = NewObjects()
		if s.unsynced {
			o = NewUnsyncedObjects()
		}
		s.objects[reflect.TypeOf(obj)] = o
	}
	return o
}

// Put holds each object in the Objects of its kind, as Objects.Put does.
func (s *Sources) Put(objs ...client.Object) {
	for _, obj := range objs {
		s.For(obj).Put(obj)
	}
}

// Remove drops each object from the Objects of its kind, as Objects.Remove does.
func (s *Sources) Remove(objs ...client.Object) {
	for _, obj := range objs {
		s.For(obj).Remove(client.ObjectKeyFromObject(obj))
	}
}

func resourceVersion(obj client.Object) uint64 {
	rv, _ := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
	return rv
}
