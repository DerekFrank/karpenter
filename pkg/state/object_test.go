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
	"math/rand/v2"
	"sync"
	"sync/atomic"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

type objectNodeClaims = Store[types.NamespacedName, *v1.NodeClaim, struct{}]

func newObjectNodeClaims(from *statetest.Objects) *objectNodeClaims {
	return objectStoreOf[types.NamespacedName, *v1.NodeClaim, struct{}](from)
}

// commitLate commits stale under its name, as a notification that read it before a newer version, or before the
// object's removal, commits once that has: then it reads the object again, as each notification's apply does after it
// commits.
func commitLate(nodeClaims *objectNodeClaims, stale *v1.NodeClaim) {
	n := nodeClaims.s.objects.(*objects[types.NamespacedName, *v1.NodeClaim, struct{}])
	name := client.ObjectKeyFromObject(stale)
	n.commit(name, name, stale, true)
	n.apply(name)
}

// named returns a NodeClaim with only the name name, which names one to Objects.
func namedNodeClaim(name string) *v1.NodeClaim {
	return &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

// changes counts the changes the store notifies.
func changes(store *objectNodeClaims) *atomic.Int64 {
	var n atomic.Int64
	store.subscribe(func(Change[types.NamespacedName, *v1.NodeClaim, struct{}]) { n.Add(1) })
	return &n
}

// recount returns the usage of each NodePool counted from the objects the store holds.
func recount(nodeClaims *objectNodeClaims) map[string]poolFields {
	want := map[string]poolFields{}
	for k, e := range nodeClaims.List() {
		u := usageOf(k, e)
		f := want[poolOf(k, e)]
		f.poolUsage = u.Update(f.poolUsage, usage{})
		want[poolOf(k, e)] = f
	}
	return want
}

var _ = ginkgo.Describe("ObjectStore", func() {
	var objects *statetest.Objects
	var nodeClaims *objectNodeClaims
	var s *pools
	ginkgo.BeforeEach(func() {
		objects = statetest.NewObjects()
		nodeClaims = newObjectNodeClaims(objects)
		s = newPools()
		DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf, usageOf, usageField)
	})

	ginkgo.It("should apply the newest version on each notification, and drop the entry once it's gone", func() {
		objects.Put(nodeClaim("a", "x", 1, "2"))
		Expect(fields(s, "x")).To(cpuAndCount(2, 1))
		objects.Put(nodeClaim("a", "y", 3, "4"))
		Expect(fields(s, "x")).To(cpuAndCount(0, 0))
		Expect(fields(s, "y")).To(cpuAndCount(4, 1))
		objects.Remove(namedNodeClaim("a"))
		_, ok := nodeClaims.Get(types.NamespacedName{Name: "a"})
		Expect(ok).To(BeFalse())
		Expect(pooled(s)).To(BeEmpty())
	})
	ginkgo.It("should do nothing for a duplicate delivery", func() {
		var changes, dispatched int
		nodeClaims.subscribe(func(Change[types.NamespacedName, *v1.NodeClaim, struct{}]) { changes++ })
		counts := NewStore[string, string, dispatchFields]()
		DeriveFrom(EntryTile(nodeClaims.Reader), counts, poolOf, func(_ types.NamespacedName, e nodeClaimEntry) counted {
			dispatched++
			return counted{Name: e.Object.Name, CPU: e.Object.Status.Capacity.Cpu().Value()}
		}, dispatchesField)
		nc := nodeClaim("a", "x", 1, "2")
		objects.Put(nc)
		Expect(changes).To(Equal(1))
		before := dispatched
		objects.Put(nc.DeepCopy())
		objects.Notify(namedNodeClaim("a"))
		Expect(changes).To(Equal(1), "changes for a version the store holds, want none")
		Expect(dispatched).To(Equal(before), "contributions computed for a version the store holds, want none")
		Expect(fields(counts, "x").dispatches).To(Equal(dispatches{Updates: 1, CPU: 2}))
	})
	ginkgo.It("should end equal to a recount when it skips intermediate versions", func() {
		// Versions the notifications never see: the source moves on before each is applied.
		objects.Hold(nodeClaim("a", "x", 1, "1"))
		objects.Hold(nodeClaim("a", "y", 2, "2"))
		objects.Hold(nodeClaim("b", "y", 3, "3"))
		objects.Hold(nodeClaim("a", "z", 4, "5"))
		objects.Notify(namedNodeClaim("a"))
		objects.Notify(namedNodeClaim("b"))
		Expect(pooled(s)).To(Equal(recount(nodeClaims)))
		Expect(fields(s, "z")).To(cpuAndCount(5, 1))
		Expect(fields(s, "y")).To(cpuAndCount(3, 1))
	})
	ginkgo.It("should drop a stale read of an object it removed while its source still holds it", func() {
		key := types.NamespacedName{Name: "a"}
		kubeClient := objects.Client(&v1.NodeClaim{})
		stale := nodeClaim("a", "x", 0, "1")
		stale.ResourceVersion, stale.UID = "", "a-1"
		Expect(kubeClient.Create(ctx, stale)).To(Succeed())
		objects.Put(stale.DeepCopy())
		// The overlay hides the object it deleted while the informer still holds it.
		Expect(kubeClient.Delete(ctx, stale.DeepCopy())).To(Succeed())
		_, ok := nodeClaims.Get(key)
		Expect(ok).To(BeFalse(), "the store once the source hides the object as deleted")
		changed := changes(nodeClaims)
		commitLate(nodeClaims, stale)
		Expect(changed.Load()).To(BeZero(), "changes once a read from before the removal commits, want it dropped")
		objects.Remove(stale)
		_, ok = nodeClaims.s.slots.Load(key)
		Expect(ok).To(BeFalse(), "the slot once the source drops the object, want its gone UID pruned")
	})
	// A notification that read the object before its removal commits after the removal's own notification, once the
	// source has dropped the object's UID, so nothing in the slot remembers it: the store reads again after committing.
	ginkgo.It("should drop a read from before a removal that commits after it", func() {
		key := types.NamespacedName{Name: "a"}
		stale := nodeClaim("a", "x", 1, "1")
		commitLate(nodeClaims, stale)
		_, ok := nodeClaims.Get(key)
		Expect(ok).To(BeFalse(), "the store holds the object a read from before its removal returned")
	})
	ginkgo.It("should drop an old UID's stale event once the name is recreated with a new UID", func() {
		key := types.NamespacedName{Name: "a"}
		old := nodeClaim("a", "x", 1, "1")
		objects.Put(old)
		replacement := nodeClaim("a", "y", 5, "4")
		replacement.UID = "a-2"
		objects.Put(replacement)
		changed := changes(nodeClaims)
		commitLate(nodeClaims, old)
		Expect(changed.Load()).To(BeZero(), "changes once the old UID's event arrives late")
		e, _ := nodeClaims.Get(key)
		Expect(e.Object.UID).To(Equal(types.UID("a-2")), "the store once the old UID's event arrives late")
		Expect(pooled(s)).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{CPU: 4, Count: 1}}}))
	})
	ginkgo.It("should keep the newer version when an older read commits late", func() {
		key := types.NamespacedName{Name: "a"}
		stale := nodeClaim("a", "x", 1, "1")
		objects.Put(nodeClaim("a", "y", 2, "2"))
		changed := changes(nodeClaims)
		commitLate(nodeClaims, stale)
		Expect(changed.Load()).To(BeZero(), "changes once an older read commits late")
		e, _ := nodeClaims.Get(key)
		Expect(e.Object.ResourceVersion).To(Equal("2"))
		Expect(pooled(s)).To(Equal(recount(nodeClaims)))
	})
	ginkgo.It("should drop the old object's contributions when a new UID replaces it", func() {
		key := types.NamespacedName{Name: "a"}
		objects.Put(nodeClaim("a", "x", 1, "2"))
		replacement := nodeClaim("a", "y", 5, "4")
		replacement.UID = "a-2"
		objects.Put(replacement)
		e, ok := nodeClaims.Get(key)
		Expect(ok).To(BeTrue())
		Expect(e.Object.UID).To(Equal(types.UID("a-2")))
		Expect(pooled(s)).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{CPU: 4, Count: 1}}}))
	})
	ginkgo.It("should converge on the newest version under concurrent notifications for one key", func() {
		key := types.NamespacedName{Name: "a"}
		var rv atomic.Uint64
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Go(func() {
				for i := range 500 {
					objects.Put(nodeClaim("a", fmt.Sprintf("pool-%d", (i+w)%3), rv.Add(1), "1"))
					objects.Notify(namedNodeClaim("a"))
				}
			})
		}
		wg.Wait()
		newest, _ := objects.Get(namedNodeClaim("a"))
		e, _ := nodeClaims.Get(key, client.UnsafeDisableDeepCopy)
		Expect(e.Object).To(BeIdenticalTo(newest))
		Expect(pooled(s)).To(Equal(recount(nodeClaims)))
	})
	ginkgo.It("should converge on a recount under concurrent writes, removals and replacements", func() {
		var rv atomic.Uint64
		var wg sync.WaitGroup
		// The API server never reuses a UID, so a name removed comes back as a new incarnation, with a new UID.
		var mu sync.Mutex
		incarnation := map[string]int{}
		for w := range 4 {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(uint64(w), 7)) //nolint:gosec
				for range 2000 {
					name := fmt.Sprintf("nc-%d", r.IntN(20))
					// Each change is made under the lock, as the informer's store changes one event at a time, and notified
					// outside it, so notifications run concurrently and out of order.
					mu.Lock()
					switch r.IntN(6) {
					case 0:
						incarnation[name]++
						objects.Drop(namedNodeClaim(name))
					case 1:
						incarnation[name]++
						fallthrough
					default:
						nc := nodeClaim(name, fmt.Sprintf("pool-%d", r.IntN(3)), rv.Add(1), fmt.Sprint(1+r.IntN(4)))
						nc.UID = types.UID(fmt.Sprintf("%s-%d", name, incarnation[name]))
						objects.Hold(nc)
					}
					mu.Unlock()
					objects.Notify(namedNodeClaim(name))
				}
			})
		}
		wg.Wait()
		held := objects.List(&v1.NodeClaim{})
		for _, o := range held {
			k := client.ObjectKeyFromObject(o)
			e, ok := nodeClaims.Get(k, client.UnsafeDisableDeepCopy)
			Expect(ok).To(BeTrue(), "%s, want the store to hold it", k)
			Expect(e.Object).To(BeIdenticalTo(o), "%s, want the newest version", k)
		}
		stored := 0
		for range nodeClaims.List() {
			stored++
		}
		Expect(stored).To(Equal(len(held)))
		Expect(pooled(s)).To(Equal(recount(nodeClaims)))
	})
	ginkgo.It("should hold the newest version by name", func() {
		nodeClaims, _, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		put(nodeClaims, nodeClaim("a", "x", 1, "8"))
		e, _ := nodeClaims.Get(types.NamespacedName{Name: "a"})
		Expect(e.Object.ResourceVersion).To(Equal("2"), "a's version after an older version")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		_, ok := nodeClaims.Get(types.NamespacedName{Name: "a"})
		Expect(ok).To(BeFalse(), "a is still there once forgotten")
	})
	ginkgo.It("should replace an object recreated under its name when its delete is missed", func() {
		nodeClaims, s, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		recreated := nodeClaim("a", "y", 5, "4")
		recreated.UID = "a-2"
		put(nodeClaims, recreated)
		_, ok := s.Get("x")
		Expect(ok).To(BeFalse(), "the replaced object still contributes to x")
		Expect(fields(s, "y")).To(cpuAndCount(4, 1), "y, want the recreated object's")
		put(nodeClaims, nodeClaim("a", "x", 3, "2"))
		_, ok = s.Get("x")
		Expect(ok).To(BeFalse(), "a late version of the replaced object contributed again")
	})
	ginkgo.It("should hold Derived for a key until its object arrives", func() {
		nodeClaims := newNodeClaims()
		byName := objectStore[types.NamespacedName, *v1.NodeClaim, poolFields]()
		DeriveFrom(EntryTile(nodeClaims.Reader), byName, func(_ types.NamespacedName, e nodeClaimEntry) types.NamespacedName {
			return types.NamespacedName{Name: e.Object.Labels[v1.NodePoolLabelKey]}
		}, usageOf, usageField)
		var notes int
		byName.subscribe(func(Change[types.NamespacedName, *v1.NodeClaim, poolFields]) { notes++ })
		put(nodeClaims, nodeClaim("a", "b", 1, "2"))
		_, ok := byName.Get(types.NamespacedName{Name: "b"})
		Expect(ok).To(BeFalse(), "b's entry exists before its object")
		Expect(byName.List()).To(BeEmpty(), "List returned an entry without its object")
		Expect(notes).To(BeZero(), "an entry that doesn't exist notified")
		put(byName, nodeClaim("b", "", 2, "8"))
		e, ok := byName.Get(types.NamespacedName{Name: "b"})
		Expect(ok).To(BeTrue(), "b's entry once its object arrived")
		Expect(e.Derived).To(cpuAndCount(2, 1), "b's Derived once its object arrived, want what waited for it")
		Expect(notes).To(Equal(1), "notes once the object arrived")
	})
})

var _ = ginkgo.Describe("ObjectStore over the overlay", func() {
	var objects *statetest.Objects
	var kubeClient *overlay.Client
	var nodeClaims *objectNodeClaims
	var s *pools
	var nc *v1.NodeClaim
	ginkgo.BeforeEach(func() {
		objects = statetest.NewObjects()
		kubeClient = objects.Client(&v1.NodeClaim{})
		nodeClaims = newObjectNodeClaims(objects)
		s = newPools()
		DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf, func(_ types.NamespacedName, e nodeClaimEntry) usage {
			return usage{CPU: lo.Ternary[int64](e.Object.DeletionTimestamp.IsZero(), 0, 1), Count: 1}
		}, usageField)
		nc = nodeClaim("a", "x", 0, "1")
		nc.ResourceVersion, nc.UID = "", "a-1"
		Expect(kubeClient.Create(ctx, nc)).To(Succeed())
		objects.Put(nc.DeepCopy())
	})
	held := func() (*v1.NodeClaim, bool) {
		e, ok := nodeClaims.Get(client.ObjectKeyFromObject(nc), client.UnsafeDisableDeepCopy)
		return e.Object, ok
	}

	ginkgo.It("should keep its write when the informer delivers an older version late", func() {
		stale := nc.DeepCopy()
		stored := nc.DeepCopy()
		nc.Labels[v1.NodePoolLabelKey] = "y"
		Expect(kubeClient.Patch(ctx, nc, client.MergeFrom(stored))).To(Succeed())
		Expect(fields(s, "y")).To(cpuAndCount(0, 1), "y once the patch returns")
		// The informer delivers the version it holds, from before the patch.
		objects.Notify(stale)
		got, _ := held()
		Expect(got.ResourceVersion).To(Equal(nc.ResourceVersion), "the store's version after a late delivery of an older one")
		Expect(pooled(s)).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{Count: 1}}}))
		objects.Put(nc.DeepCopy())
		cached, _ := objects.Get(nc)
		got, _ = held()
		Expect(got).To(BeIdenticalTo(cached), "the store's object once the informer delivers the version, want the informer's own")
	})
	ginkgo.It("should do nothing when the informer delivers the version it holds again", func() {
		var changes int
		nodeClaims.subscribe(func(Change[types.NamespacedName, *v1.NodeClaim, struct{}]) { changes++ })
		objects.Notify(nc)
		Expect(changes).To(Equal(0))
	})
	ginkgo.It("should hide what it deleted from reads and the store once the delete returns, even if the informer delivers it again", func() {
		stale := nc.DeepCopy()
		Expect(kubeClient.Delete(ctx, nc)).To(Succeed())
		_, ok := held()
		Expect(ok).To(BeFalse(), "the store once the delete returns")
		Expect(pooled(s)).To(BeEmpty(), "the contributions once the delete returns")
		objects.Notify(stale)
		_, ok = held()
		Expect(ok).To(BeFalse(), "the store once the informer delivers the deleted object again")
		Expect(pooled(s)).To(BeEmpty())
		err := kubeClient.Get(ctx, client.ObjectKeyFromObject(nc), &v1.NodeClaim{})
		Expect(err).To(HaveOccurred())
		list := &v1.NodeClaimList{}
		Expect(kubeClient.List(ctx, list)).To(Succeed())
		Expect(list.Items).To(BeEmpty())

		objects.Remove(stale)
		replacement := nodeClaim("a", "z", 0, "1")
		replacement.ResourceVersion, replacement.UID = "", "a-2"
		// The fake client numbers each object's versions from 1, below what the informer has delivered, so the informer delivers
		// the new object rather than the overlay holding it.
		Expect(kubeClient.Create(ctx, replacement)).To(Succeed())
		objects.Put(replacement.DeepCopy())
		got, ok := held()
		Expect(ok).To(BeTrue(), "a new object under the name")
		Expect(got.UID).To(Equal(types.UID("a-2")))
		Expect(pooled(s)).To(Equal(map[string]poolFields{"z": {poolUsage: poolUsage{Count: 1}}}))
	})
	ginkgo.It("should hold an object a finalizer keeps as deleting, and drop it once the finalizer goes", func() {
		stored := nc.DeepCopy()
		nc.Finalizers = []string{v1.TerminationFinalizer}
		Expect(kubeClient.Patch(ctx, nc, client.MergeFrom(stored))).To(Succeed())
		objects.Put(nc.DeepCopy())

		Expect(kubeClient.Delete(ctx, nc)).To(Succeed())
		got, ok := held()
		Expect(ok).To(BeTrue(), "the store once the delete returns, want the terminating NodeClaim")
		Expect(got.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(pooled(s)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 1, Count: 1}}}), "x once the delete returns, want the NodeClaim counted as deleting")
		read := &v1.NodeClaim{}
		Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(nc), read)).To(Succeed())
		Expect(read.DeletionTimestamp.IsZero()).To(BeFalse())
		list := &v1.NodeClaimList{}
		Expect(kubeClient.List(ctx, list)).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("DeletionTimestamp", Not(BeNil()))))

		terminating := nc.DeepCopy()
		stored = nc.DeepCopy()
		nc.Finalizers = nil
		Expect(kubeClient.Patch(ctx, nc, client.MergeFrom(stored))).To(Succeed())
		_, ok = held()
		Expect(ok).To(BeFalse(), "the store once the finalizer's removal returns")
		Expect(pooled(s)).To(BeEmpty())
		objects.Put(terminating)
		_, ok = held()
		Expect(ok).To(BeFalse(), "the store once the informer delivers the terminating NodeClaim late")
		Expect(kubeClient.List(ctx, list)).To(Succeed())
		Expect(list.Items).To(BeEmpty())
	})
})

var _ = ginkgo.Describe("ObjectStore sweep", func() {
	ginkgo.It("should run the Derives of every key its source held at sync before it reports synced, whichever goroutine committed the key", func() {
		from := statetest.NewUnsyncedObjects()
		nodeClaims := newObjectNodeClaims(from)
		ginkgo.DeferCleanup(nodeClaims.Close)
		pools := NewStore[string, string, poolFields]()
		ginkgo.DeferCleanup(pools.Close)
		// The first recompute, on the goroutine whose notification commits the NodeClaim, blocks until the spec
		// releases it, as a delivery still pending on another goroutine would be.
		release := make(chan struct{})
		var calls atomic.Int32
		DeriveFrom(EntryTile(nodeClaims.Reader), pools,
			func(types.NamespacedName, Entry[*v1.NodeClaim, struct{}]) string { return "pool" },
			func(types.NamespacedName, Entry[*v1.NodeClaim, struct{}]) Count {
				if calls.Add(1) == 1 {
					<-release
				}
				return 1
			},
			func(f *poolFields) *int { return &f.Reserved })
		ginkgo.DeferCleanup(func() { close(release) })

		go from.Put(&v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "nc", UID: "uid"}})
		Eventually(calls.Load).Should(BeEquivalentTo(1), "the informer-side delivery is pending")

		from.SetSynced()
		ctx, cancel := context.WithCancel(context.Background())
		ginkgo.DeferCleanup(cancel)
		go func() { _ = nodeClaims.Start(ctx) }()
		Eventually(nodeClaims.Synced).Should(BeTrue())
		e, _ := pools.Get("pool")
		Expect(e.Derived.Reserved).To(Equal(1), "synced before the Derive from the store ran for a key it held at sync")
	})
})
