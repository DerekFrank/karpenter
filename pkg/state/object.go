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

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// StoreOption configures a store: WithClock, and WithFilter for an object store.
type StoreOption interface{ storeOption() }

type clockOption struct{ clock clock.WithDelayedExecution }

func (clockOption) storeOption() {}

// WithClock makes the store's intent values lapse at their Until, and its claims expire, on clk, rather than on the
// real clock, such as the operator's clock, which a suite steps. clk has AfterFunc, as the real and fake clocks do, or
// WithClock panics.
func WithClock(clk clock.Clock) StoreOption {
	delayed, ok := clk.(clock.WithDelayedExecution)
	if !ok {
		panic(fmt.Sprintf("WithClock of a %T, which has no AfterFunc", clk))
	}
	return clockOption{clock: delayed}
}

type filterOption[S client.Object] struct{ in func(S) bool }

func (filterOption[S]) storeOption() {}

// WithFilter holds only the objects in accepts. A store holds every object of its kind, and a Derive's zero key does
// the filtering; a filter is for a kind whose objects cost memory to hold, measured first.
func WithFilter[S client.Object](in func(S) bool) StoreOption { return filterOption[S]{in: in} }

// keyOf returns the func that keys an object of a store keyed by K by its namespaced name: a string K keys a
// cluster-scoped object by its name, and a types.NamespacedName K by the namespaced name itself. The key is a function
// of the name, since a removal has no object to key. Any other K panics.
func keyOf[K comparable]() func(types.NamespacedName) K {
	if key, ok := any(func(name types.NamespacedName) string { return name.Name }).(func(types.NamespacedName) K); ok {
		return key
	}
	if key, ok := any(func(name types.NamespacedName) types.NamespacedName { return name }).(func(types.NamespacedName) K); ok {
		return key
	}
	panic(fmt.Sprintf("an object store keyed by %T: key one by string or types.NamespacedName", *new(K)))
}

// NewObjectStore returns the store of the objects of kind S that from holds, keyed by K: by name for a string K, and by
// namespaced name for a types.NamespacedName K; any other K panics. It's level-triggered: on each key from notifies, it
// reads that object's newest version from from and holds it, or drops the entry once from no longer holds it, so a
// version from skips, repeats or delivers late never reaches it. A new UID under a name replaces the object, which
// drops its entry's intent. from is the overlay client's Source for the kind, under the manager and in suites. It's
// synced once from is and it has applied every key from held then; Start waits for that, as a manager runnable.
func NewObjectStore[K comparable, S client.Object, D, I any](from Newest, opts ...StoreOption) *Store[K, S, D, I] {
	key := keyOf[K]()
	in := func(S) bool { return true }
	var clk clock.WithDelayedExecution = clock.RealClock{}
	for _, opt := range opts {
		switch o := opt.(type) {
		case filterOption[S]:
			in = o.in
		case clockOption:
			clk = o.clock
		default:
			panic(fmt.Sprintf("%T doesn't configure a store of %T keyed by %T", opt, *new(S), *new(K)))
		}
	}
	c := newCore[K, S, D, I](clk)
	n := &newestOf[K, S, D, I]{core: c, from: from, key: key, in: in}
	c.feed = n
	n.unsubscribe = from.Subscribe(n.apply)
	if from.HasSynced() {
		n.sweep()
	}
	return &Store[K, S, D, I]{Reader[K, S, D, I]{c}}
}

// feeder feeds an object store from its kind's newest versions.
type feeder interface {
	start(ctx context.Context) error
	synced() bool
	// stop stops following the source.
	stop()
}

// Start waits for an object store's source to sync, then applies every object it holds, until ctx is done. It
// implements manager.Runnable.
func (s *Store[K, O, D, I]) Start(ctx context.Context) error {
	if s.s.feed == nil {
		<-ctx.Done()
		return nil
	}
	return s.s.feed.start(ctx)
}

// identity is an object's UID, or its namespaced name for an object that has none because it never went through the
// API server.
func identity(obj client.Object) types.UID {
	if uid := obj.GetUID(); uid != "" {
		return uid
	}
	return types.UID(client.ObjectKeyFromObject(obj).String())
}
