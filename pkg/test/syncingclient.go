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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// syncTimeout bounds a write's wait for the cache and cluster state to see it. A write the cache never sees fails the
// write, so a spec never runs on a cache or a store that hasn't seen what it wrote.
const syncTimeout = 30 * time.Second

// SyncingClient is a suite's client: the third party the controller under test shares the cluster with. It writes to
// the API server directly, not through the overlay, so its writes reach the cache and cluster state through the
// informer, as another writer's do. Each write returns once the cache holds it and, for a kind a store built over
// Sources follows, once every such store holds it, or its removal, then once each Awaiter has settled what follows from
// it. It learns that by observing: each store reads the object from its Source on each key the overlay notifies, and
// the client records what the Source served before each notification the store has finished applying. It never
// notifies a store itself. It reads through the overlay client, as the controller under test does.
type SyncingClient struct {
	// Client is the overlay client, which the SyncingClient reads through.
	*overlay.Client
	// writer writes to the API server without the overlay recording the write.
	writer client.Client
	// direct reads the API server, for a write that returns no object, such as a Binding.
	direct client.Reader

	mu sync.Mutex
	// observed are the Sources of the stores following each kind, which a write of the kind waits on.
	observed map[schema.GroupKind]map[*observedSource]struct{}
	// awaiters are what each write waits for once the stores hold it.
	awaiters map[Awaiter]struct{}
}

// NewSyncingClient returns a client that reads through overlaid, and writes through writer, which shares overlaid's
// cache but not its overlay, then waits for overlaid's cache and the stores following its Sources to see each write.
func NewSyncingClient(overlaid *overlay.Client, writer client.Client, direct client.Reader) *SyncingClient {
	return &SyncingClient{Client: overlaid, writer: writer, direct: direct, observed: map[schema.GroupKind]map[*observedSource]struct{}{},
		awaiters: map[Awaiter]struct{}{}}
}

// Sources returns the overlay's Source of obj's kind, observed, or nil for a kind the overlay doesn't overlay. A suite
// builds cluster state over it, as env.Sources, with expectations.NewClusterState, so that each write through the
// client returns once every store following obj's kind holds it.
func (c *SyncingClient) Sources(obj client.Object) state.Newest {
	src, err := c.Source(obj)
	if err != nil {
		return nil
	}
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return nil
	}
	return &observedSource{Source: src, kind: gvk.GroupKind(), client: c, applied: map[types.NamespacedName]served{}}
}

// observedSource is a Source one store follows, which records, for each key, what the Source served before the latest
// notification the store finished applying: the store holds that version, or a newer one, or its removal.
type observedSource struct {
	*overlay.Source
	kind   schema.GroupKind
	client *SyncingClient

	mu      sync.Mutex
	applied map[types.NamespacedName]served
}

// served is what a Source served under a key: an object's UID and resourceVersion, or nothing. seq orders the reads.
type served struct {
	seq    uint64
	exists bool
	uid    types.UID
	rv     uint64
}

// seq orders every observedSource's reads.
var seq atomic.Uint64

func (s *observedSource) read(key types.NamespacedName) served {
	n := seq.Add(1)
	obj, ok := s.Get(key)
	if !ok {
		return served{seq: n}
	}
	return served{seq: n, exists: true, uid: obj.GetUID(), rv: resourceVersion(obj)}
}

// Subscribe subscribes fn, the store's apply, and records what the Source served before each notification once fn
// returns, since fn reads the Source again and holds what it reads. A store subscribes as it's built, then sweeps the
// Source's keys before it returns if the Source has synced, or later, once it does: Keys records each key as the sweep
// reads it, which holds only for a sweep that runs before cluster state is built, so Subscribe fails a Source that
// hasn't synced.
func (s *observedSource) Subscribe(fn func(types.NamespacedName)) func() {
	if !s.HasSynced() {
		panic(fmt.Sprintf("a store subscribed to the %s Source before it synced, so it would sweep the Source's keys after it's built, and Keys would record keys the store doesn't hold yet", s.kind))
	}
	stop := s.Source.Subscribe(func(key types.NamespacedName) {
		before := s.read(key)
		fn(key)
		s.recordApplied(key, before)
	})
	s.client.observe(s, true)
	return func() {
		stop()
		s.client.observe(s, false)
	}
}

// Keys returns the Source's keys, which a store reads to sweep them as it's built, and records what the Source serves
// under each: the sweep reads each again and holds that version or a newer one before the store's constructor, and so
// cluster.New, returns, since Subscribe admits only a synced Source, which a store sweeps as it's built.
func (s *observedSource) Keys() []types.NamespacedName {
	keys := s.Source.Keys()
	for _, key := range keys {
		s.recordApplied(key, s.read(key))
	}
	return keys
}

func (s *observedSource) recordApplied(key types.NamespacedName, v served) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.seq > s.applied[key].seq {
		s.applied[key] = v
	}
}

func (s *observedSource) get(key types.NamespacedName) (served, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.applied[key]
	return v, ok
}

func (c *SyncingClient) observe(s *observedSource, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !on {
		delete(c.observed[s.kind], s)
		return
	}
	if c.observed[s.kind] == nil {
		c.observed[s.kind] = map[*observedSource]struct{}{}
	}
	c.observed[s.kind][s] = struct{}{}
}

// stores returns the observed Sources of obj's kind.
func (c *SyncingClient) stores(obj client.Object) []*observedSource {
	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var sources []*observedSource
	for s := range c.observed[gvk.GroupKind()] {
		sources = append(sources, s)
	}
	return sources
}

// servedBy describes what each store recorded under key: the UID and resourceVersion the Source served before the
// latest notification the store finished applying, or that it recorded nothing.
func servedBy(stores []*observedSource, key types.NamespacedName) func() string {
	return func() string {
		described := make([]string, 0, len(stores))
		for i, s := range stores {
			switch v, ok := s.get(key); {
			case !ok:
				described = append(described, fmt.Sprintf("store %d recorded nothing", i))
			case !v.exists:
				described = append(described, fmt.Sprintf("store %d last served nothing", i))
			default:
				described = append(described, fmt.Sprintf("store %d last served uid %q, resourceVersion %d", i, v.uid, v.rv))
			}
		}
		return strings.Join(described, "; ")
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
	// BeforeWrite is called before a write of obj, or its removal, so that it can read what the stores hold before the
	// write. It returns what the write waits for once the cache and the stores hold it, or its removal: a func, called
	// with the object as written, that returns once what follows from the write has settled, or an error once ctx,
	// bounded by the write's sync timeout, is done.
	BeforeWrite(obj client.Object) Await
}

// Await is what an Awaiter waits for of a write: see Awaiter.BeforeWrite.
type Await func(ctx context.Context, obj client.Object) error

// awaits are what a write waits for of each Awaiter.
type awaits []Await

// before calls each Awaiter before a write of obj, and returns what the write waits for of each.
func (c *SyncingClient) before(obj client.Object) awaits {
	return lo.Map(c.Awaiters(), func(a Awaiter, _ int) Await { return a.BeforeWrite(obj) })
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
func (c *SyncingClient) awaited(ctx context.Context, obj client.Object, w awaits) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	for _, await := range w {
		if err := await(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

// synced waits until the cache and every store following obj's kind hold obj's version, or a newer one, then for each
// Awaiter.
func (c *SyncingClient) synced(ctx context.Context, obj client.Object, w awaits) error {
	if err := c.holds(ctx, obj); err != nil {
		return err
	}
	return c.awaited(ctx, obj, w)
}

// removed waits until neither the cache nor any store following obj's kind holds obj, then for each Awaiter.
func (c *SyncingClient) removed(ctx context.Context, obj client.Object, w awaits) error {
	if err := c.drops(ctx, obj); err != nil {
		return err
	}
	return c.awaited(ctx, obj, w)
}

// holds waits until the cache, and every store following obj's kind, hold obj's version, or a newer one.
func (c *SyncingClient) holds(ctx context.Context, obj client.Object) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if stores := c.stores(obj); len(stores) > 0 {
		key, rv := client.ObjectKeyFromObject(obj), resourceVersion(obj)
		return await(ctx, "cluster state", obj, servedBy(stores, key), func(ctx context.Context) (bool, error) {
			for _, s := range stores {
				v, ok := s.get(key)
				switch {
				case !ok:
					return false, nil
				case v.exists && v.uid == obj.GetUID() && v.rv >= rv:
				case v.exists && v.uid != obj.GetUID() && v.rv > rv:
				case v.exists:
					return false, nil
				default:
					// The store holds nothing under the key: it saw obj's removal if the API server doesn't have obj.
					if gone, err := c.gone(ctx, obj); err != nil || !gone {
						return false, err
					}
				}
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
	if stores := c.stores(obj); len(stores) > 0 {
		key := client.ObjectKeyFromObject(obj)
		return await(ctx, "cluster state to drop", obj, servedBy(stores, key), func(context.Context) (bool, error) {
			for _, s := range stores {
				if v, ok := s.get(key); !ok || (v.exists && (obj.GetUID() == "" || v.uid == obj.GetUID())) {
					return false, nil
				}
			}
			return true, nil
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
func (c *SyncingClient) refreshed(ctx context.Context, obj client.Object, w awaits) error {
	current := obj.DeepCopyObject().(client.Object)
	if err := c.direct.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		if apierrors.IsNotFound(err) {
			return c.removed(ctx, obj, w)
		}
		if uncached(err) {
			// A kind the client can't read back, such as an applied object of a kind outside the scheme, has nothing to
			// wait for.
			return nil
		}
		return err
	}
	return c.synced(ctx, current, w)
}

func (c *SyncingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	// A Binding's create returns no object: wait for the pod it binds, as the API server has it.
	if _, ok := obj.(*corev1.Binding); ok {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace(), Name: obj.GetName()}}
		w := c.before(pod)
		if err := c.writer.Create(ctx, obj, opts...); err != nil {
			return err
		}
		return c.refreshed(ctx, pod, w)
	}
	w := c.before(obj)
	if err := c.writer.Create(ctx, obj, opts...); err != nil {
		return err
	}
	return c.synced(ctx, obj, w)
}

func (c *SyncingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	w := c.before(obj)
	if err := c.writer.Update(ctx, obj, opts...); err != nil {
		return err
	}
	return c.written(ctx, obj, w)
}

func (c *SyncingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	w := c.before(obj)
	if err := c.writer.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	return c.written(ctx, obj, w)
}

// written waits for a write that returned obj: the object as stored, or one the write removed, such as an update that
// removes the last finalizer of an object being deleted.
func (c *SyncingClient) written(ctx context.Context, obj client.Object, w awaits) error {
	if obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) == 0 {
		return c.removed(ctx, obj, w)
	}
	return c.synced(ctx, obj, w)
}

// Delete waits for a delete: the object as the delete left it, which the API server returns when a finalizer holds it,
// or its removal.
func (c *SyncingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	rv := obj.GetResourceVersion()
	w := c.before(obj)
	if err := c.writer.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	if obj.GetResourceVersion() != rv && obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) > 0 {
		return c.synced(ctx, obj, w)
	}
	return c.refreshed(ctx, obj, w)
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
	w := lo.Map(items, func(item runtime.Object, _ int) awaits { return c.before(item.(client.Object)) })
	if err := c.writer.DeleteAllOf(ctx, obj, opts...); err != nil {
		return err
	}
	for i, item := range items {
		if err := c.refreshed(ctx, item.(client.Object), w[i]); err != nil {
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
	w := c.before(target)
	if err := c.writer.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	return c.refreshed(ctx, target, w)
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
	w := s.parent.before(obj)
	if err := s.SubResourceClient.Create(ctx, obj, subResource, opts...); err != nil {
		return err
	}
	return s.parent.refreshed(ctx, obj, w)
}

func (s *syncingSubResourceClient) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w := s.parent.before(obj)
	if err := s.SubResourceClient.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if (&client.SubResourceUpdateOptions{}).ApplyOptions(opts).SubResourceBody != nil {
		return s.parent.refreshed(ctx, obj, w)
	}
	return s.parent.written(ctx, obj, w)
}

func (s *syncingSubResourceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	w := s.parent.before(obj)
	if err := s.SubResourceClient.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	if (&client.SubResourcePatchOptions{}).ApplyOptions(opts).SubResourceBody != nil {
		return s.parent.refreshed(ctx, obj, w)
	}
	return s.parent.written(ctx, obj, w)
}

// Apply waits for the object the apply configuration names, as the API server has it.
func (s *syncingSubResourceClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	target, err := s.parent.applyTarget(obj)
	if err != nil {
		return err
	}
	w := s.parent.before(target)
	if err := s.SubResourceClient.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	return s.parent.refreshed(ctx, target, w)
}

func resourceVersion(obj client.Object) uint64 {
	rv, _ := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
	return rv
}
