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
	"fmt"
	"sync"
	"time"

	"github.com/samber/lo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

func NodeClaimNodePoolFieldIndexer(ctx context.Context) func(cache.Cache) error {
	return func(c cache.Cache) error {
		return c.IndexField(ctx, &v1.NodeClaim{}, nodeclaimutils.NodePoolIndex, nodeclaimutils.IndexNodePool)
	}
}

// NodeClaimCache is an informer cache of NodeClaims, indexed by NodePool, whose watch events a test can withhold, so
// that the cache shows writes late, as the operator's cache can. While events aren't withheld, List first waits for
// the cache to show every NodeClaim as the apiserver has it, so a test that never withholds them reads as if uncached.
type NodeClaimCache struct {
	cache.Cache
	apiserver client.Reader

	mu   sync.Mutex
	held chan struct{} // closed when Resume delivers the withheld events; nil while delivering
}

func NewNodeClaimCache(ctx context.Context, env *Environment) *NodeClaimCache {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		<-env.Done
		cancel()
	}()
	c := &NodeClaimCache{apiserver: lo.Must(client.New(env.Config, client.Options{Scheme: scheme.Scheme}))}
	c.Cache = lo.Must(cache.New(env.Config, cache.Options{Scheme: scheme.Scheme, NewInformer: c.newInformer}))
	lo.Must0(NodeClaimNodePoolFieldIndexer(ctx)(c.Cache))
	go func() { lo.Must0(c.Start(ctx)) }()
	if !c.WaitForCacheSync(ctx) {
		panic("nodeclaim cache failed to sync")
	}
	return c
}

// Hold waits for the cache to catch up, then withholds its watch events until Resume.
func (c *NodeClaimCache) Hold(ctx context.Context) {
	lo.Must0(c.sync(ctx))
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held == nil {
		c.held = make(chan struct{})
	}
}

// Resume delivers the withheld watch events, in order, and the events that follow.
func (c *NodeClaimCache) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held != nil {
		close(c.held)
		c.held = nil
	}
}

func (c *NodeClaimCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.mu.Lock()
	held := c.held != nil
	c.mu.Unlock()
	if !held {
		if err := c.sync(ctx); err != nil {
			return err
		}
	}
	return c.Cache.List(ctx, list, opts...)
}

// sync waits for the cache to have every NodeClaim the apiserver has, at the same resourceVersion.
func (c *NodeClaimCache) sync(ctx context.Context) error {
	versions := func(r client.Reader) (map[string]string, error) {
		list := &v1.NodeClaimList{}
		if err := r.List(ctx, list); err != nil {
			return nil, err
		}
		return lo.SliceToMap(list.Items, func(nc v1.NodeClaim) (string, string) { return nc.Name, nc.ResourceVersion }), nil
	}
	if err := wait.PollUntilContextTimeout(ctx, 5*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		want, err := versions(c.apiserver)
		if err != nil {
			return false, err
		}
		got, err := versions(c.Cache)
		return err == nil && lo.ElementsMatch(lo.Entries(want), lo.Entries(got)), err
	}); err != nil {
		return fmt.Errorf("waiting for the nodeclaim cache to sync, %w", err)
	}
	return nil
}

func (c *NodeClaimCache) newInformer(lw toolscache.ListerWatcher, obj runtime.Object, resync time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
	listWatch := lw.(*toolscache.ListWatch)
	watchFunc := listWatch.WatchFuncWithContext
	listWatch.WatchFuncWithContext = func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		w, err := watchFunc(ctx, opts)
		if err != nil {
			return nil, err
		}
		return c.withhold(w), nil
	}
	return toolscache.NewSharedIndexInformer(listWatch, obj, resync, indexers)
}

// withhold relays the watch's events, each once delivery isn't held.
func (c *NodeClaimCache) withhold(w watch.Interface) watch.Interface {
	h := &heldWatch{Interface: w, events: make(chan watch.Event), stop: make(chan struct{})}
	go func() {
		defer close(h.events)
		for event := range w.ResultChan() {
			c.mu.Lock()
			held := c.held
			c.mu.Unlock()
			if held != nil {
				select {
				case <-held:
				case <-h.stop:
					return
				}
			}
			select {
			case h.events <- event:
			case <-h.stop:
				return
			}
		}
	}()
	return h
}

type heldWatch struct {
	watch.Interface
	events chan watch.Event
	stop   chan struct{}
	once   sync.Once
}

func (h *heldWatch) ResultChan() <-chan watch.Event { return h.events }

func (h *heldWatch) Stop() {
	h.once.Do(func() { close(h.stop) })
	h.Interface.Stop()
}
