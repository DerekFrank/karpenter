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

package test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/awslabs/operatorpkg/state/overlay"
)

// syncTimeout bounds a write's wait for the cache and cluster state to see it. A write the cache never sees fails the
// write, so a spec never runs on a cache or a store that hasn't seen what it wrote.
const syncTimeout = 30 * time.Second

// SyncingClient is a suite's client: the third party the controller under test shares the cluster with. It writes to
// the API server directly, not through the overlay, so its writes reach the cache and cluster state through the
// informer, as another writer's do. Each write returns once the cache holds it and, for a kind the overlay overlays,
// once every store following the overlay's Source of the kind holds it, or its removal, then once each Awaiter has
// settled what follows from it. It learns that by observing the informers the overlay listens to: the overlay handles
// each event on the informer's goroutine, and notifies each store following its Source, which applies the event's key,
// and runs the DerivedFields from it, before the overlay's handler returns, so the client records what the Source served
// before each event the overlay has finished handling. It never notifies a store itself. It reads through the overlay
// client, as the controller under test does.
type SyncingClient struct {
	// Client is the overlay client, which the SyncingClient reads through.
	*overlay.Client
	// writer writes to the API server without the overlay recording the write.
	writer client.Client
	// direct reads the API server, for a write that returns no object, such as a Binding.
	direct client.Reader

	mu sync.Mutex
	// observed is what the overlay's Source of each kind it overlays served under each key before the latest event of
	// the key the overlay finished handling, which a write of the kind waits on.
	observed map[schema.GroupKind]map[types.NamespacedName]served
	// awaiters are what each write waits for once the stores hold it.
	awaiters map[Awaiter]struct{}
}

// NewSyncingClient overlays kinds on writer, a client that reads through informers' cache, and returns a client that
// reads through that overlay, and writes through writer, which the overlay doesn't record, then waits for the cache and
// the stores following the overlay's Sources to see each write. The overlay is its Client, which the controller under
// test writes through.
func NewSyncingClient(ctx context.Context, writer client.Client, informers cache.Informers, direct client.Reader, kinds ...client.Object) (*SyncingClient, error) {
	c := &SyncingClient{writer: writer, direct: direct, observed: map[schema.GroupKind]map[types.NamespacedName]served{},
		awaiters: map[Awaiter]struct{}{}}
	overlaid, err := overlay.New(ctx, writer, observingInformers{Informers: informers, client: c}, kinds...)
	if err != nil {
		return nil, err
	}
	c.Client = overlaid
	return c, nil
}

// served is what a Source served under a key: an object's UID and resourceVersion, or nothing. seq orders the reads.
type served struct {
	seq    uint64
	exists bool
	uid    types.UID
	rv     uint64
}

// seq orders every read the SyncingClients record.
var seq atomic.Uint64

// observingInformers are the informers the overlay listens to, each of whose event handlers, the overlay's, records
// what the overlay's Source served before each event once it has handled it.
type observingInformers struct {
	cache.Informers
	client *SyncingClient
}

func (i observingInformers) GetInformer(ctx context.Context, obj client.Object, opts ...cache.InformerGetOption) (cache.Informer, error) {
	informer, err := i.Informers.GetInformer(ctx, obj, opts...)
	if err != nil {
		return nil, err
	}
	gvk, err := apiutil.GVKForObject(obj, i.client.writer.Scheme())
	if err != nil {
		return nil, err
	}
	return observingInformer{Informer: informer, client: i.client, kind: gvk.GroupKind(), example: obj}, nil
}

// observingInformer is an informer whose event handlers record what the overlay's Source of its kind served before
// each event, once they've handled it.
type observingInformer struct {
	cache.Informer
	client  *SyncingClient
	kind    schema.GroupKind
	example client.Object
}

// GetStore is the informer's store, which the overlay reads.
func (i observingInformer) GetStore() toolscache.Store {
	return i.Informer.(interface{ GetStore() toolscache.Store }).GetStore()
}

func (i observingInformer) AddEventHandler(handler toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	i.client.observe(i.kind)
	return i.Informer.AddEventHandler(observingHandler{ResourceEventHandler: handler, informer: i})
}

// observingHandler is the overlay's handler of an informer's events, which records what the overlay's Source served
// before each event once the overlay has handled it.
type observingHandler struct {
	toolscache.ResourceEventHandler
	informer observingInformer
}

func (h observingHandler) OnAdd(obj any, isInInitialList bool) {
	h.observed(obj, func() { h.ResourceEventHandler.OnAdd(obj, isInInitialList) })
}

func (h observingHandler) OnUpdate(old, obj any) {
	h.observed(obj, func() { h.ResourceEventHandler.OnUpdate(old, obj) })
}

func (h observingHandler) OnDelete(obj any) {
	h.observed(obj, func() { h.ResourceEventHandler.OnDelete(obj) })
}

// observed reads what the Source serves under the event's key, handles the event, and then records the read: each
// store following the Source read it again while the overlay handled the event, so it holds that version, or a newer
// one, or its removal.
func (h observingHandler) observed(raw any, handle func()) {
	if tombstone, ok := raw.(toolscache.DeletedFinalStateUnknown); ok {
		raw = tombstone.Obj
	}
	obj, ok := raw.(client.Object)
	src, err := h.informer.client.Source(h.informer.example)
	if !ok || err != nil {
		handle()
		return
	}
	key := client.ObjectKeyFromObject(obj)
	before := read(src, key)
	handle()
	h.informer.client.recordServed(h.informer.kind, key, before)
}

func read(src *overlay.Source, key types.NamespacedName) served {
	n := seq.Add(1)
	obj, ok := src.Get(key)
	if !ok {
		return served{seq: n}
	}
	return served{seq: n, exists: true, uid: obj.GetUID(), rv: resourceVersion(obj)}
}

// observe records that the overlay handles the events of kind.
func (c *SyncingClient) observe(kind schema.GroupKind) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.observed[kind] == nil {
		c.observed[kind] = map[types.NamespacedName]served{}
	}
}

func (c *SyncingClient) recordServed(kind schema.GroupKind, key types.NamespacedName, v served) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.seq > c.observed[kind][key].seq {
		c.observed[kind][key] = v
	}
}

// observedKind returns obj's kind, and whether the overlay handles its events.
func (c *SyncingClient) observedKind(obj client.Object) (schema.GroupKind, bool) {
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return schema.GroupKind{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.observed[gvk.GroupKind()]
	return gvk.GroupKind(), ok
}

// served returns what the Source of kind served under key before the latest event of it the overlay handled.
func (c *SyncingClient) served(kind schema.GroupKind, key types.NamespacedName) (served, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.observed[kind][key]
	return v, ok
}

// servedBy describes what the client recorded under key: the UID and resourceVersion the Source served before the
// latest event of it the overlay handled, or that it recorded nothing.
func (c *SyncingClient) servedBy(kind schema.GroupKind, key types.NamespacedName) func() string {
	return func() string {
		switch v, ok := c.served(kind, key); {
		case !ok:
			return "the overlay handled no event of it"
		case !v.exists:
			return "the overlay last served nothing"
		default:
			return fmt.Sprintf("the overlay last served uid %q, resourceVersion %d", v.uid, v.rv)
		}
	}
}

// uncached returns whether err is a read of a kind the client can't serve, rather than of an object: a kind the RESTMapper
// or the scheme doesn't know, one the cache doesn't cache, or one the API server can't get.
func uncached(err error) bool {
	return meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) || errors.As(err, new(cache.ErrResourceNotCached)) ||
		apierrors.IsMethodNotSupported(err)
}

// await polls done until it returns true, backing off from 1ms to 20ms, or fails once ctx is done, with what detail,
// if it's set, describes then.
func await(ctx context.Context, what string, obj client.Object, detail func() string, done func(context.Context) (bool, error)) error {
	for interval := time.Millisecond; ; interval = min(interval*3/2, 20*time.Millisecond) {
		ok, err := done(ctx)
		if err != nil || ok {
			return err
		}
		select {
		case <-ctx.Done():
			if detail != nil {
				return fmt.Errorf("waiting for %s of %T %s (uid %q, resourceVersion %q), %s, %w",
					what, obj, client.ObjectKeyFromObject(obj), obj.GetUID(), obj.GetResourceVersion(), detail(), ctx.Err())
			}
			return fmt.Errorf("waiting for %s of %T %s, %w", what, obj, client.ObjectKeyFromObject(obj), ctx.Err())
		case <-time.After(interval):
		}
	}
}

// Awaiter is what a write waits for once the cache and the stores hold what it wrote, or its removal, such as the
// publish of the instance types of an env-run instance type feed (expectations.NewClusterState), which observes the
// stores and never notifies one itself.
type Awaiter interface {
	// AwaitWrite is called once the cache and the stores hold a write of obj, or its removal, with the object as
	// written. It returns once what follows from the write has settled, or an error once ctx, bounded by the write's
	// sync timeout, is done.
	AwaitWrite(ctx context.Context, obj client.Object) error
}

// AddAwaiter makes each write wait for a, and fail with its error. It returns a func that removes a.
func (c *SyncingClient) AddAwaiter(a Awaiter) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.awaiters[a] = struct{}{}
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.awaiters, a)
	}
}

// Awaiters returns the Awaiters AddAwaiter added.
func (c *SyncingClient) Awaiters() []Awaiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	awaiters := make([]Awaiter, 0, len(c.awaiters))
	for a := range c.awaiters {
		awaiters = append(awaiters, a)
	}
	return awaiters
}

// awaited waits for each Awaiter of a write of obj.
func (c *SyncingClient) awaited(ctx context.Context, obj client.Object) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	for _, a := range c.Awaiters() {
		if err := a.AwaitWrite(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

// synced waits until the cache and every store following obj's kind hold obj's version, or a newer one, then for each
// Awaiter.
func (c *SyncingClient) synced(ctx context.Context, obj client.Object) error {
	if err := c.holds(ctx, obj); err != nil {
		return err
	}
	return c.awaited(ctx, obj)
}

// removed waits until neither the cache nor any store following obj's kind holds obj, then for each Awaiter.
func (c *SyncingClient) removed(ctx context.Context, obj client.Object) error {
	if err := c.drops(ctx, obj); err != nil {
		return err
	}
	return c.awaited(ctx, obj)
}

// holds waits until the cache, and every store following obj's kind, hold obj's version, or a newer one.
func (c *SyncingClient) holds(ctx context.Context, obj client.Object) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if kind, ok := c.observedKind(obj); ok {
		key, rv := client.ObjectKeyFromObject(obj), resourceVersion(obj)
		return await(ctx, "cluster state", obj, c.servedBy(kind, key), func(ctx context.Context) (bool, error) {
			switch v, ok := c.served(kind, key); {
			case !ok:
				return false, nil
			case v.exists && v.uid == obj.GetUID() && v.rv >= rv:
			case v.exists && v.uid != obj.GetUID() && v.rv > rv:
			case v.exists:
				return false, nil
			default:
				// The stores hold nothing under the key: they saw obj's removal if the API server doesn't have obj.
				return c.gone(ctx, obj)
			}
			return true, nil
		})
	}
	return await(ctx, "the cache", obj, nil, func(ctx context.Context) (bool, error) {
		cached := obj.DeepCopyObject().(client.Object)
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), cached); err != nil {
			if uncached(err) {
				// A kind the cache can't serve has no cached copy to wait for.
				return true, nil
			}
			return false, client.IgnoreNotFound(err)
		}
		return cached.GetUID() != obj.GetUID() || resourceVersion(cached) >= resourceVersion(obj), nil
	})
}

// gone returns whether the API server doesn't hold obj, by its UID.
func (c *SyncingClient) gone(ctx context.Context, obj client.Object) (bool, error) {
	current := obj.DeepCopyObject().(client.Object)
	if err := c.direct.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	return current.GetUID() != obj.GetUID(), nil
}

// drops waits until neither the cache nor any store following obj's kind holds obj.
func (c *SyncingClient) drops(ctx context.Context, obj client.Object) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if kind, ok := c.observedKind(obj); ok {
		key := client.ObjectKeyFromObject(obj)
		return await(ctx, "cluster state to drop", obj, c.servedBy(kind, key), func(context.Context) (bool, error) {
			v, ok := c.served(kind, key)
			return ok && (!v.exists || (obj.GetUID() != "" && v.uid != obj.GetUID())), nil
		})
	}
	return await(ctx, "the cache to drop", obj, nil, func(ctx context.Context) (bool, error) {
		cached := obj.DeepCopyObject().(client.Object)
		err := c.Get(ctx, client.ObjectKeyFromObject(obj), cached)
		if apierrors.IsNotFound(err) || uncached(err) {
			return true, nil
		}
		return err == nil && obj.GetUID() != "" && cached.GetUID() != obj.GetUID(), err
	})
}

// refreshed waits for the cache and cluster state to see the object under obj's key as the API server has it now, for
// a write that returns no object, such as a Binding or an eviction.
func (c *SyncingClient) refreshed(ctx context.Context, obj client.Object) error {
	current := obj.DeepCopyObject().(client.Object)
	if err := c.direct.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		if apierrors.IsNotFound(err) {
			return c.removed(ctx, obj)
		}
		if uncached(err) {
			// A kind the client can't read back, such as an applied object of a kind outside the scheme, has nothing to
			// wait for.
			return nil
		}
		return err
	}
	return c.synced(ctx, current)
}

func (c *SyncingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	// A Binding's create returns no object: wait for the pod it binds, as the API server has it.
	if _, ok := obj.(*corev1.Binding); ok {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace(), Name: obj.GetName()}}
		if err := c.writer.Create(ctx, obj, opts...); err != nil {
			return err
		}
		return c.refreshed(ctx, pod)
	}
	if err := c.writer.Create(ctx, obj, opts...); err != nil {
		return err
	}
	return c.synced(ctx, obj)
}

func (c *SyncingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := c.writer.Update(ctx, obj, opts...); err != nil {
		return err
	}
	return c.written(ctx, obj)
}

func (c *SyncingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := c.writer.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	return c.written(ctx, obj)
}

// written waits for a write that returned obj: the object as stored, or one the write removed, such as an update that
// removes the last finalizer of an object being deleted.
func (c *SyncingClient) written(ctx context.Context, obj client.Object) error {
	if obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) == 0 {
		return c.removed(ctx, obj)
	}
	return c.synced(ctx, obj)
}

// Delete waits for a delete: the object as the delete left it, which the API server returns when a finalizer holds it,
// or its removal. It reads the object the delete left through client.ReturnRemainingObject.
func (c *SyncingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	rv := obj.GetResourceVersion()
	// A delete by name waits for the object it deleted to drop, by its UID: waiting for the name to empty would wait out
	// the timeout on a writer that recreates the name meanwhile.
	uid := obj.GetUID()
	if uid == "" {
		current := obj.DeepCopyObject().(client.Object)
		if err := c.direct.Get(ctx, client.ObjectKeyFromObject(obj), current); err == nil {
			uid = current.GetUID()
		}
	}
	if err := c.writer.Delete(ctx, obj, append(slices.Clip(opts), client.ReturnRemainingObject)...); err != nil {
		return err
	}
	if obj.GetUID() == "" {
		obj.SetUID(uid)
	}
	if obj.GetResourceVersion() != rv && obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) > 0 {
		return c.synced(ctx, obj)
	}
	return c.refreshed(ctx, obj)
}

// DeleteAllOf waits for the removal of each object the delete removed, and for each one a finalizer holds as deleting.
func (c *SyncingClient) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	options := (&client.DeleteAllOfOptions{}).ApplyOptions(opts)
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return err
	}
	list, err := c.Scheme().New(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
	if err != nil {
		return err
	}
	if err := c.direct.List(ctx, list.(client.ObjectList), &options.ListOptions); err != nil {
		return err
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return err
	}
	if err := c.writer.DeleteAllOf(ctx, obj, opts...); err != nil {
		return err
	}
	for _, item := range items {
		if err := c.refreshed(ctx, item.(client.Object)); err != nil {
			return err
		}
	}
	return nil
}

// Apply waits for the object the apply configuration names, as the API server has it.
func (c *SyncingClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	target, err := c.applyTarget(obj)
	if err != nil {
		return err
	}
	if err := c.writer.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	return c.refreshed(ctx, target)
}

// applyTarget is the object an apply configuration names, which a write of it waits for as the API server has it.
func (c *SyncingClient) applyTarget(obj runtime.ApplyConfiguration) (client.Object, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw); err != nil {
		return nil, err
	}
	var target client.Object = u
	if typed, err := c.Scheme().New(u.GroupVersionKind()); err == nil {
		if o, ok := typed.(client.Object); ok {
			o.SetNamespace(u.GetNamespace())
			o.SetName(u.GetName())
			target = o
		}
	}
	return target, nil
}

func (c *SyncingClient) Status() client.SubResourceWriter { return c.SubResource("status") }

func (c *SyncingClient) SubResource(subResource string) client.SubResourceClient {
	return &syncingSubResourceClient{SubResourceClient: c.writer.SubResource(subResource), parent: c}
}

type syncingSubResourceClient struct {
	client.SubResourceClient
	parent *SyncingClient
}

// Create waits for the object the subresource belongs to, such as an evicted pod, as the API server has it.
func (s *syncingSubResourceClient) Create(ctx context.Context, obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
	if err := s.SubResourceClient.Create(ctx, obj, subResource, opts...); err != nil {
		return err
	}
	return s.parent.refreshed(ctx, obj)
}

func (s *syncingSubResourceClient) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := s.SubResourceClient.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if (&client.SubResourceUpdateOptions{}).ApplyOptions(opts).SubResourceBody != nil {
		return s.parent.refreshed(ctx, obj)
	}
	return s.parent.written(ctx, obj)
}

func (s *syncingSubResourceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if err := s.SubResourceClient.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	if (&client.SubResourcePatchOptions{}).ApplyOptions(opts).SubResourceBody != nil {
		return s.parent.refreshed(ctx, obj)
	}
	return s.parent.written(ctx, obj)
}

// Apply waits for the object the apply configuration names, as the API server has it.
func (s *syncingSubResourceClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	target, err := s.parent.applyTarget(obj)
	if err != nil {
		return err
	}
	if err := s.SubResourceClient.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	return s.parent.refreshed(ctx, target)
}

func resourceVersion(obj client.Object) uint64 {
	rv, _ := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
	return rv
}
