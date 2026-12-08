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
	"context"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// Objects are fake informers, a cache.Informers that a test fills in place of the API server's watches, under a real
// overlay client: a store built over the client's Sources, as cluster.New builds them, follows what the test Puts and
// Removes, through the overlay, without an API server. It's for pkg/state's primitive specs, benchmarks, and the
// exceptions pkg/state/AGENTS.md's Testing section lists by spec text. Every other suite follows the env's overlay
// client, and writes through the API server.
//
// Each informer delivers an event on the goroutine that makes the change, once its store holds the change, as an
// informer's handler runs once its indexer does. Only the methods the overlay calls are implemented.
type Objects struct {
	cache.Informers

	mu        sync.Mutex
	informers map[reflect.Type]*informer
	unsynced  bool
	// versions is the newest resourceVersion the Objects have held or assigned, across kinds, as etcd's revision is.
	versions uint64
	// stamped is the resourceVersion the Objects last assigned under each kind and name.
	stamped map[stampKey]string
	// client is the overlay over the informers.
	client *overlay.Client
}

type stampKey struct {
	kind reflect.Type
	key  types.NamespacedName
}

func NewObjects() *Objects {
	o := &Objects{informers: map[reflect.Type]*informer{}, stamped: map[stampKey]string{}}
	o.client = lo.Must(overlay.New(context.Background(), fake.NewClientBuilder().WithScheme(scheme.Scheme).Build(), o))
	return o
}

// NewUnsyncedObjects returns Objects whose informers report they haven't synced until SetSynced, as informers before
// their first List.
func NewUnsyncedObjects() *Objects {
	o := NewObjects()
	o.unsynced = true
	return o
}

// SetSynced reports that the informer of every kind has synced.
func (o *Objects) SetSynced() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.unsynced = false
	for _, i := range o.informers {
		i.synced.Store(true)
	}
}

// Client returns the overlay client over the Objects' informers, overlaying kinds, as cluster.New takes it. The client
// writes to a fake client of its own, which no informer watches.
func (o *Objects) Client(kinds ...client.Object) *overlay.Client {
	lo.Must0(o.client.Overlay(context.Background(), kinds...))
	return o.client
}

// Source returns the overlay client's Source of obj's kind, which it overlays on first use, as NewObjectStore takes it.
func (o *Objects) Source(obj client.Object) *overlay.Source {
	return lo.Must(o.Client(obj).Source(obj))
}

// GetInformer returns the fake informer of obj's kind, which it makes on first use.
func (o *Objects) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	return o.informerFor(obj), nil
}

func (o *Objects) informerFor(obj client.Object) *informer {
	o.mu.Lock()
	defer o.mu.Unlock()
	t := reflect.TypeOf(obj)
	i, ok := o.informers[t]
	if !ok {
		i = &informer{store: toolscache.NewStore(toolscache.MetaNamespaceKeyFunc), kind: t}
		i.synced.Store(!o.unsynced)
		o.informers[t] = i
	}
	return i
}

// Put holds each object in the informer of its kind, and delivers its event, unless it's an older version of the
// object held under its name. An object with another UID replaces the one held. Put versions each object as the API
// server would: an object without a UID takes the UID of the object held under its name, or a new one, and one without
// a resourceVersion, or with the one Put last assigned under its name, takes the next resourceVersion, so it's newest.
func (o *Objects) Put(objs ...client.Object) {
	for _, obj := range objs {
		i := o.informerFor(obj)
		o.mu.Lock()
		cur, ok := i.get(obj)
		o.versionLocked(i, obj, cur, ok)
		if ok && cur.GetUID() == obj.GetUID() && resourceVersion(obj) <= resourceVersion(cur) {
			o.mu.Unlock()
			continue
		}
		lo.Must0(i.store.Update(obj))
		o.mu.Unlock()
		if ok {
			i.update(cur, obj)
		} else {
			i.add(obj)
		}
	}
}

// Hold holds obj in the informer of its kind without delivering an event, for a test of the versions an event skips.
func (o *Objects) Hold(obj client.Object) {
	i := o.informerFor(obj)
	o.mu.Lock()
	defer o.mu.Unlock()
	cur, ok := i.get(obj)
	o.versionLocked(i, obj, cur, ok)
	lo.Must0(i.store.Update(obj))
}

// versionLocked gives obj a UID and a resourceVersion, as Put describes.
func (o *Objects) versionLocked(i *informer, obj, cur client.Object, ok bool) {
	if obj.GetUID() == "" {
		uid := uuid.NewUUID()
		if ok {
			uid = cur.GetUID()
		}
		obj.SetUID(uid)
	}
	key := stampKey{kind: i.kind, key: client.ObjectKeyFromObject(obj)}
	if rv := obj.GetResourceVersion(); rv == "" || rv == o.stamped[key] {
		o.versions++
		obj.SetResourceVersion(strconv.FormatUint(o.versions, 10))
		o.stamped[key] = obj.GetResourceVersion()
		return
	}
	o.versions = max(o.versions, resourceVersion(obj))
}

// Remove drops each object, by its kind and name, from the informer of its kind, and delivers its delete.
func (o *Objects) Remove(objs ...client.Object) {
	for _, obj := range objs {
		i := o.informerFor(obj)
		o.mu.Lock()
		cur, ok := i.get(obj)
		if ok {
			lo.Must0(i.store.Delete(cur))
		}
		o.mu.Unlock()
		i.delete(lo.Ternary(ok, cur, obj))
	}
}

// Drop drops obj, by its kind and name, from the informer of its kind without delivering an event, for a test that
// delivers one separately.
func (o *Objects) Drop(obj client.Object) {
	i := o.informerFor(obj)
	o.mu.Lock()
	defer o.mu.Unlock()
	if cur, ok := i.get(obj); ok {
		lo.Must0(i.store.Delete(cur))
	}
}

// Notify delivers an event of the object named as obj is, of its kind: an update of the object the informer holds, or
// a delete when it holds none, as an informer does for a change its store holds.
func (o *Objects) Notify(obj client.Object) {
	i := o.informerFor(obj)
	if cur, ok := i.get(obj); ok {
		i.update(cur, cur)
		return
	}
	i.delete(obj)
}

// Get returns the object the informer of obj's kind holds under obj's name.
func (o *Objects) Get(obj client.Object) (client.Object, bool) {
	return o.informerFor(obj).get(obj)
}

// List returns the objects the informer of obj's kind holds.
func (o *Objects) List(obj client.Object) []client.Object {
	return lo.Map(o.informerFor(obj).store.List(), func(o any, _ int) client.Object { return o.(client.Object) })
}

// informer is the fake informer of one kind: a store, which the overlay reads, and the handlers it delivers each
// event to. Only the methods the overlay calls are implemented.
type informer struct {
	cache.Informer
	kind   reflect.Type
	store  toolscache.Store
	synced atomic.Bool

	mu       sync.RWMutex
	handlers []toolscache.ResourceEventHandler
}

func (i *informer) GetStore() toolscache.Store { return i.store }

func (i *informer) HasSynced() bool { return i.synced.Load() }

func (i *informer) AddEventHandler(h toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.handlers = append(i.handlers, h)
	return nil, nil
}

func (i *informer) get(obj client.Object) (client.Object, bool) {
	cur, ok := lo.Must2(i.store.GetByKey(toolscache.NewObjectName(obj.GetNamespace(), obj.GetName()).String()))
	if !ok {
		return nil, false
	}
	return cur.(client.Object), true
}

func (i *informer) each(fn func(toolscache.ResourceEventHandler)) {
	i.mu.RLock()
	handlers := i.handlers
	i.mu.RUnlock()
	for _, h := range handlers {
		fn(h)
	}
}

func (i *informer) add(obj client.Object) {
	i.each(func(h toolscache.ResourceEventHandler) { h.OnAdd(obj, false) })
}

func (i *informer) update(old, obj client.Object) {
	i.each(func(h toolscache.ResourceEventHandler) { h.OnUpdate(old, obj) })
}

func (i *informer) delete(obj client.Object) {
	i.each(func(h toolscache.ResourceEventHandler) { h.OnDelete(obj) })
}

func resourceVersion(obj client.Object) uint64 {
	rv, _ := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
	return rv
}
