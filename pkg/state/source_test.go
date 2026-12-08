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
	"sync/atomic"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

func newQueue() workqueue.TypedRateLimitingInterface[reconcile.Request] {
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	ginkgo.DeferCleanup(queue.ShutDown)
	return queue
}

// drain returns the names queued, once each, in the order they were first queued.
func drain(queue workqueue.TypedRateLimitingInterface[reconcile.Request]) []string {
	var names []string
	for queue.Len() > 0 {
		req, _ := queue.Get()
		names = append(names, req.Name)
		queue.Done(req)
		queue.Forget(req)
	}
	return names
}

func set[K comparable, O any](s *Store[K, O, struct{}, struct{}], key K, obj O) {
	s.Feed(key, obj)
}

func unset[K comparable, O any](s *Store[K, O, struct{}, struct{}], key K) {
	var zero O
	s.Feed(key, zero)
}

var _ = ginkgo.Describe("Store Source", func() {
	ginkgo.It("should enqueue its keys and their changes", func() {
		// Wake: a store keyed by something other than a name enqueues one empty request.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		counts := NewStore[types.NamespacedName, int, struct{}, struct{}]()
		a, b := types.NamespacedName{Namespace: "ns", Name: "a"}, types.NamespacedName{Namespace: "ns", Name: "b"}
		set(counts, a, 1)
		queue := newQueue()
		Expect(counts.Source(nil).Start(ctx, queue)).To(Succeed())
		set(counts, b, 1)
		set(counts, b, 1)
		unset(counts, a)
		req1, _ := queue.Get()
		req2, _ := queue.Get()
		Expect(req1.NamespacedName).To(Equal(a), "want ns/a first, held at Start, then gone")
		Expect(req2.NamespacedName).To(Equal(b), "want ns/b second")
		Expect(queue.Len()).To(Equal(0), "want ns/b once, as its second write changed nothing")
	})
	ginkgo.It("should enqueue only keys that appear, disappear, or whose narrowed fields change", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		type fields struct{ Narrow, Other int }
		store := NewStore[string, fields, struct{}, struct{}]()
		set(store, "held", fields{Narrow: 1})
		queue := newQueue()
		narrow := TileOf(store.Reader, func(_ string, e Entry[fields, struct{}, struct{}]) volumeTile {
			return volumeTile{Size: int64(e.Object.Narrow)}
		})
		Expect(func() { NewStore[string, fields, struct{}, struct{}]().Source(narrow) }).To(PanicWith(ContainSubstring("a Tile of another")))
		Expect(store.Source(narrow).Start(ctx, queue)).To(Succeed())
		Expect(drain(queue)).To(Equal([]string{"held"}), "want every key held at Start")

		set(store, "held", fields{Narrow: 1, Other: 2})
		Expect(drain(queue)).To(BeEmpty(), "want nothing for a change outside the narrowed fields")
		set(store, "held", fields{Narrow: 3, Other: 2})
		Expect(drain(queue)).To(Equal([]string{"held"}), "want the key whose narrowed fields changed")
		set(store, "new", fields{Other: 1})
		Expect(drain(queue)).To(Equal([]string{"new"}), "want a key that appears, whatever its narrowed fields")
		unset(store, "new")
		Expect(drain(queue)).To(Equal([]string{"new"}), "want a key that disappears")
	})
	ginkgo.It("should reject keys that can't name a request", func() {
		Expect(NewStore[int, int, struct{}, struct{}]().Source(nil).Start(ctx, newQueue())).ToNot(Succeed(), "started a source over a store keyed by int")
	})
	// A Derive's target notifies only when what's contributed changes.
	ginkgo.It("should notify from a Derive's target only when its contributions change", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		type usage struct{ Pods, CPU int }
		nodes := NewStore[string, usage, struct{}, struct{}]()
		type podCount struct{ Pods int }
		pods := NewStore[string, string, podCount, struct{}]()
		Derive(nodes.Reader, pods, func(key string, e Entry[usage, struct{}, struct{}]) string {
			return lo.Ternary(e.Object.Pods > 0, key, "")
		},
			func(_ string, e Entry[usage, struct{}, struct{}]) Value[int] { return Value[int]{V: e.Object.Pods} },
			func(f *podCount) *int { return &f.Pods })
		queue := newQueue()
		Expect(pods.Source(nil).Start(ctx, queue)).To(Succeed())
		set(nodes, "a", usage{Pods: 1, CPU: 1})
		set(nodes, "a", usage{Pods: 1, CPU: 2})
		Expect(drain(queue)).To(Equal([]string{"a"}), "want a once for its pod, and not for its CPU changing")
		unset(nodes, "a")
		Expect(drain(queue)).To(Equal([]string{"a"}), "want a as its pods went away")
	})
	ginkgo.It("should wait for its store to sync", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		from := statetest.NewUnsyncedObjects()
		nodeClaims := NewObjectStore[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent](from)
		pools := newPools()
		Derive(nodeClaims.Reader, pools, poolOf, usageOf, usageField)
		waitCtx, waitCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer waitCancel()
		Expect(pools.Source(nil).WaitForSync(waitCtx)).ToNot(Succeed(), "WaitForSync returned before the store its fields derive from synced")
		go func() { _ = nodeClaims.Start(ctx) }()
		from.SetSynced()
		Expect(pools.Source(nil).WaitForSync(ctx)).To(Succeed())
	})
})

var _ = ginkgo.Describe("Wake", func() {
	ginkgo.It("should count each change before it enqueues it, through a Wake of a Wake", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		a := NewStore[string, int, struct{}, struct{}]()
		set(a, "x", 1)
		var counted atomic.Int64
		queue := newQueue()
		Expect(Wake(nil, Wake(func() { counted.Add(1) }, a.Source(nil))).Start(ctx, queue)).To(Succeed())
		Expect(counted.Load()).To(Equal(int64(1)), "want the key held at Start counted")
		set(a, "y", 1)
		Expect(counted.Load()).To(Equal(int64(2)), "want the change counted")
		Expect(drain(queue)).To(Equal([]string{""}))
	})
	ginkgo.It("should panic on a source that isn't a store's or a Wake", func() {
		Expect(func() { Wake(nil, Requires()) }).To(PanicWith(ContainSubstring("isn't a store's Source or a Wake")))
	})
	ginkgo.It("should fold every change into one request", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		a, b := NewStore[string, int, struct{}, struct{}](), NewStore[string, string, struct{}, struct{}]()
		set(a, "x", 1)
		queue := newQueue()
		Expect(Wake(nil, a.Source(nil), b.Source(nil)).Start(ctx, queue)).To(Succeed())
		set(a, "y", 1)
		set(b, "z", "set")
		Expect(drain(queue)).To(Equal([]string{""}), "want one empty request for the existing key and both changes")
	})
})
