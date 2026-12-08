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
	"context"
	"fmt"
	"reflect"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Source is the store as a controller-runtime source narrowed to a Tile of its entries: it enqueues a request for every
// entry the store holds, then for each key that appears, disappears, or whose tile of Old and of New differ, by the
// tile's Equal. A nil tile is every change of an entry. The tile runs twice on every change of the store, and is a Tile
// of this store, or Source panics, so a controller's wake and a DeriveFrom can share one. The request names the object
// the key is: a key is a name, or a types.NamespacedName. A store keyed by anything else, such as the synthetic
// Cluster{}, is a source only under Wake, which enqueues one empty request.
func (r Reader[K, O, D, I]) Source(tile StoreTile[K, O, D, I]) source.SyncingSource {
	if tile != nil && tile.reader().s != r.s {
		panic(fmt.Sprintf("Source of a store of %s narrowed to a Tile of another", reflect.TypeFor[O]()))
	}
	return storeSource[K, O, D, I]{store: r, tile: tile}
}

type storeSource[K comparable, O, D, I any] struct {
	store Reader[K, O, D, I]
	// tile, if set, narrows the source to the changes of its tile.
	tile StoreTile[K, O, D, I]
}

func (src storeSource[K, O, D, I]) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	var zero K
	if _, ok := request(zero); !ok {
		return fmt.Errorf("store keyed by %T can't name a request; watch it under state.Wake", zero)
	}
	src.subscribe(ctx, func(key K) {
		r, _ := request(key)
		queue.Add(r)
	})
	return nil
}

// subscribe calls fn with every key the store holds, then with each key whose change the source enqueues, until ctx is
// done.
func (src storeSource[K, O, D, I]) subscribe(ctx context.Context, fn func(K)) {
	s := src.store
	context.AfterFunc(ctx, s.Subscribe(func(c Change[K, O, D, I]) {
		if src.changed(c) {
			fn(c.Key)
		}
	}))
	for key := range s.list() {
		fn(key)
	}
}

func (src storeSource[K, O, D, I]) wake(ctx context.Context, fn func()) {
	src.subscribe(ctx, func(K) { fn() })
}

func (src storeSource[K, O, D, I]) changed(c Change[K, O, D, I]) bool {
	if src.tile == nil || c.Existed != c.Exists {
		return true
	}
	return !src.tile.same(c)
}

func request(key any) (reconcile.Request, bool) {
	switch k := key.(type) {
	case string:
		return reconcile.Request{NamespacedName: types.NamespacedName{Name: k}}, true
	case types.NamespacedName:
		return reconcile.Request{NamespacedName: k}, true
	}
	return reconcile.Request{}, false
}

// WaitForSync returns once the store is synced, so that a controller watching it never acts on partial fields.
// controller-runtime bounds the wait with CacheSyncTimeout, which a store meets, since its feeds sync once they apply
// their first List.
func (src storeSource[K, O, D, I]) WaitForSync(ctx context.Context) error {
	return waitForSync(ctx, src.store)
}

// waker is a source Wake folds into one request: a store's Source, or a Wake.
type waker interface {
	source.SyncingSource
	// wake calls fn for every change the source enqueues, and for every key it holds when it starts, until ctx is done.
	wake(ctx context.Context, fn func())
}

// Wake makes sources enqueue one empty request for every change, for a controller that reconciles the whole cluster
// at once, such as disruption: the controller runs when something changed, and the workqueue folds the changes made
// while it runs into one more run. count, if it isn't nil, is called for each change before the request is enqueued,
// so that the run the change wakes sees it counted, for a controller that skips work while nothing it wakes on
// changed, as consolidation does; it must be cheap and never block. Each source is a store's Source or a Wake, or Wake
// panics.
func Wake(count func(), sources ...source.SyncingSource) source.SyncingSource {
	w := wakes{count: count}
	for _, src := range sources {
		s, ok := src.(waker)
		if !ok {
			panic(fmt.Sprintf("Wake of a %T, which isn't a store's Source or a Wake", src))
		}
		w.sources = append(w.sources, s)
	}
	return w
}

type wakes struct {
	count   func()
	sources []waker
}

func (w wakes) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	w.wake(ctx, func() { queue.Add(reconcile.Request{}) })
	return nil
}

func (w wakes) wake(ctx context.Context, fn func()) {
	for _, src := range w.sources {
		src.wake(ctx, func() {
			if w.count != nil {
				w.count()
			}
			fn()
		})
	}
}

func (w wakes) WaitForSync(ctx context.Context) error {
	for _, src := range w.sources {
		if err := src.WaitForSync(ctx); err != nil {
			return err
		}
	}
	return nil
}

// waitForSync returns once every store is synced, polling each 10ms, or ctx's error once it's done.
func waitForSync(ctx context.Context, stores ...Synced) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if synced(stores) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for stores to sync, %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func synced(stores []Synced) bool {
	for _, s := range stores {
		if !s.Synced() {
			return false
		}
	}
	return true
}
