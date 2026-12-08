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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	realclock "k8s.io/utils/clock"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

type poolFields struct {
	poolUsage
	Reserved int
}

// poolUsage is the field of a NodePool's fields its NodeClaims' usage contributes to.
type poolUsage struct {
	CPU   int64
	Count int
}

// usage is a NodeClaim's usage of its NodePool.
type usage struct {
	CPU   int64
	Count int
}

func (u usage) Update(f poolUsage, prev usage) poolUsage {
	f.CPU += u.CPU - prev.CPU
	f.Count += u.Count - prev.Count
	return f
}

func (usage) Covers(usage) bool { return false }

func (u usage) Equal(o usage) bool { return u == o }

// usageField is the field of a NodePool's fields its NodeClaims' usage contributes to.
func usageField(f *poolFields) *poolUsage { return &f.poolUsage }

// nodeClaimIntent is what the tests decide about a NodeClaim.
type nodeClaimIntent struct {
	Deletion   Intended[bool]
	Nomination Intended[bool]
}

type (
	nodeClaimEntry = Entry[*v1.NodeClaim, struct{}, nodeClaimIntent]
	nodeClaimStore = Store[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent]
	pools          = Store[string, string, poolFields, struct{}]
)

func nodeClaim(name, pool string, rv uint64, cpu string) *v1.NodeClaim {
	return &v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			UID:             types.UID(name),
			ResourceVersion: strconv.FormatUint(rv, 10),
			Labels:          map[string]string{v1.NodePoolLabelKey: pool},
		},
		Status: v1.NodeClaimStatus{Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}},
	}
}

func poolOf(_ types.NamespacedName, e nodeClaimEntry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

func usageOf(_ types.NamespacedName, e nodeClaimEntry) usage {
	return usage{CPU: e.Object.Status.Capacity.Cpu().Value(), Count: 1}
}

func newNodeClaims() *nodeClaimStore {
	return objectStore[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent]()
}

func newPools() *pools {
	return NewStore[string, string, poolFields, struct{}]()
}

// newStores returns an object store of NodeClaims, and a synthetic store of their usage of each NodePool derived from
// it.
func newStores() (*nodeClaimStore, *pools, *Derivation[types.NamespacedName, string, string, poolFields, struct{}, usage]) {
	nodeClaims, s := newNodeClaims(), newPools()
	return nodeClaims, s, Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
}

// sourcesOf returns the keys of the sources that contribute to key, from the Derivation's records.
func sourcesOf[K1, K2 comparable, O2, D2, I2, C any](d *Derivation[K1, K2, O2, D2, I2, C], key K2) []K1 {
	d.to.lock()
	defer d.to.unlock()
	var sources []K1
	for k, s := range d.slots {
		if r, ok := s.counted(); ok && r.has(key) {
			sources = append(sources, k)
		}
	}
	return sources
}

func fields[K comparable, O, D, I any](s *Store[K, O, D, I], key K) D {
	e, _ := s.Get(key)
	return e.Derived
}

// cpuAndCount matches poolFields with cpu and count, whatever they hold.
func cpuAndCount(cpu int64, count int) OmegaMatcher {
	return And(HaveField("CPU", cpu), HaveField("Count", count))
}

// newZeroStores returns NodeClaims that contribute zero fields to their NodePools.
func newZeroStores() (*nodeClaimStore, *pools) {
	nodeClaims, s := newNodeClaims(), newPools()
	Derive(nodeClaims.Reader, s, poolOf, func(types.NamespacedName, nodeClaimEntry) usage { return usage{} }, usageField)
	return nodeClaims, s
}

type clusterFields struct{ CPU int64 }

type poolCPU int64

func (c poolCPU) Update(f int64, prev poolCPU) int64 {
	return f + int64(c-prev)
}

func (poolCPU) Covers(poolCPU) bool { return false }

func (c poolCPU) Equal(o poolCPU) bool { return c == o }

func cpuField(f *clusterFields) *int64 { return &f.CPU }

// counted counts its Update calls, those on the zero counted that remove a source apart, to check how Derive
// dispatches.
type counted struct {
	Name string
	CPU  int64
}

type dispatches struct{ Updates, Removes, CPU int64 }

// dispatchFields holds the dispatches a Derive counts, the one field its counted contributions write.
type dispatchFields struct{ dispatches }

func dispatchesField(f *dispatchFields) *dispatches { return &f.dispatches }

func (c counted) Update(f dispatches, prev counted) dispatches {
	if c.Name == "" {
		f.Removes++
	} else {
		f.Updates++
	}
	f.CPU += c.CPU - prev.CPU
	return f
}

func (counted) Covers(counted) bool { return false }

func (c counted) Equal(o counted) bool { return c == o }

var _ = ginkgo.Describe("Join", func() {
	ginkgo.It("should put a Node's name on its NodeClaim's entry", func() {
		nodeClaims := objectStore[string, *v1.NodeClaim, linked, struct{}]()
		nodes := objectStore[string, *corev1.Node, struct{}, struct{}]()
		Derive(nodes.Reader, nodeClaims, func(_ string, e Entry[*corev1.Node, struct{}, struct{}]) string {
			if len(e.Object.OwnerReferences) == 0 {
				return ""
			}
			return e.Object.OwnerReferences[0].Name
		}, func(name string, _ Entry[*corev1.Node, struct{}, struct{}]) Value[string] {
			return Value[string]{V: name}
		}, linkedField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-a", ResourceVersion: "3"}}
		put(nodes, node)
		Expect(fields(nodeClaims, "a").Node).To(BeEmpty(), "a Node without an owner reference linked")
		node = node.DeepCopy()
		node.ResourceVersion, node.OwnerReferences = "4", []metav1.OwnerReference{{Kind: "NodeClaim", Name: "a"}}
		put(nodes, node)
		Expect(fields(nodeClaims, "a").Node).To(Equal("node-a"), "the NodeClaim's linked Node")
		remove(nodes, types.NamespacedName{Name: "node-a"})
		Expect(fields(nodeClaims, "a").Node).To(BeEmpty(), "the NodeClaim's linked Node once the Node is gone")
	})
})

// linked is a NodeClaim's linked Node.
type linked struct{ Node string }

// linkedField is the field a Node contributes its name to.
func linkedField(f *linked) *string { return &f.Node }

var _ = ginkgo.Describe("Store", func() {
	ginkgo.It("should drop a key once nothing contributes", func() {
		nodeClaims, s := newZeroStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		put(nodeClaims, nodeClaim("b", "x", 2, "0"))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		_, ok := s.Get("x")
		Expect(ok).To(BeTrue(), "dropped the key while a NodeClaim still contributes to it, even though its fields are zero")
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		_, ok = s.Get("x")
		Expect(ok).To(BeFalse(), "fields once nothing is left, want none")
	})
	ginkgo.It("should not change entries once read", func() {
		nodeClaims, s, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		read, _ := s.Get("x")
		put(nodeClaims, nodeClaim("b", "x", 2, "4"))
		Expect(read.Derived).To(Equal(poolFields{poolUsage: poolUsage{CPU: 2, Count: 1}}), "fields read before later changes")
	})
	ginkgo.It("should notify on change", func() {
		nodeClaims, s, _ := newStores()
		type note struct {
			key      string
			old, new int64
		}
		var notes []note
		s.Subscribe(func(c Change[string, string, poolFields, struct{}]) {
			notes = append(notes, note{c.Key, c.Old.Derived.CPU, c.New.Derived.CPU})
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		put(nodeClaims, nodeClaim("a", "y", 3, "2"))
		Expect(notes).To(Equal([]note{{"x", 0, 2}, {"x", 2, 0}, {"y", 0, 2}}), "want x, then x and y for the move, and nothing for changes that keep the fields")
	})
	ginkgo.It("should notify an entry added or removed with zero fields", func() {
		nodeClaims, s := newZeroStores()
		var changes []Change[string, string, poolFields, struct{}]
		unsubscribe := s.Subscribe(func(c Change[string, string, poolFields, struct{}]) {
			// The entries' versions are what an Update compares, which this spec doesn't.
			c.Old.version, c.New.version = version{}, version{}
			changes = append(changes, c)
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		want := []Change[string, string, poolFields, struct{}]{
			{Key: "x", Exists: true},
			{Key: "x", Existed: true},
		}
		Expect(changes).To(Equal(want))
		unsubscribe()
		put(nodeClaims, nodeClaim("b", "x", 2, "1"))
		Expect(changes).To(HaveLen(len(want)), "notified after unsubscribing")
	})
	ginkgo.It("should apply what its source holds and follow it on Start", func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		from := statetest.NewUnsyncedObjects()
		from.Put(nodeClaim("a", "x", 1, "2"))
		from.Put(nodeClaim("b", "x", 2, "4"))
		nodeClaims := objectStoreOf[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent](from)
		s := newPools()
		Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
		var mu sync.Mutex
		var changed []string
		s.Subscribe(func(c Change[string, string, poolFields, struct{}]) {
			mu.Lock()
			defer mu.Unlock()
			changed = append(changed, c.Key)
		})
		Expect(s.Synced()).To(BeFalse(), "the derived store is synced before its source synced")
		go func() { _ = nodeClaims.Start(ctx) }()
		from.SetSynced()
		Eventually(s.Synced).WithTimeout(10*time.Second).WithPolling(10*time.Millisecond).Should(BeTrue(), "the store didn't sync")
		Expect(fields(s, "x")).To(cpuAndCount(6, 2), "x after Start")
		from.Remove(types.NamespacedName{Name: "a"})
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "x after the source dropped a")
		mu.Lock()
		defer mu.Unlock()
		Expect(changed).To(Equal([]string{"x", "x", "x"}), "want x for each NodeClaim the source held and x for the removal")
	})
	ginkgo.It("should report Synced safely while a Derive is added", func() {
		nodeClaims, s := newNodeClaims(), newPools()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 1000 {
				_ = s.Synced()
			}
		}()
		for range 50 {
			Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
		}
		<-done
	})
	ginkgo.It("should hold an entry while it's fed or contributed to", func() {
		type nameIntent struct{ Name Intended[string] }
		nodeClaims := newNodeClaims()
		s := NewStore[string, string, poolFields, nameIntent]()
		names := testIntent(s, func(i *nameIntent) *Intended[string] { return &i.Name })
		Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
		s.Feed("x", "fed")
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		e, ok := s.Get("x")
		Expect(ok).To(BeTrue())
		Expect(e.Object).To(Equal("fed"))
		e.Intent.Name.Value = "named"
		Expect(names.Update("x", &e)).To(Succeed())
		s.Feed("x", "")
		e, ok = s.Get("x")
		Expect(ok).To(BeTrue(), "x once unfed while a contributes to it")
		Expect(e.Object).To(BeZero(), "an entry that exists by its contributions, want the zero object")
		Expect(e.Intent.Name.Value).To(Equal("named"), "the intent of an entry that still exists")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		_, ok = s.Get("x")
		Expect(ok).To(BeFalse(), "x once neither fed nor contributed to")
		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		e, ok = s.Get("x")
		Expect(ok).To(BeTrue(), "x once contributed to again")
		Expect(e.Intent.Name.Value).To(BeEmpty(), "the intent of an entry that went and came back")
	})
	ginkgo.It("should panic on Feed of an object store", func() {
		Expect(func() { newNodeClaims().Feed(types.NamespacedName{Name: "a"}, nodeClaim("a", "x", 1, "1")) }).
			To(PanicWith(ContainSubstring("Feed of an object store")))
	})
	ginkgo.It("should panic on Start of a store from NewStore", func() {
		Expect(func() { _ = NewStore[string, string, struct{}, struct{}]().Start(ctx) }).
			To(PanicWith(ContainSubstring("Start of a store from NewStore")))
	})
	ginkgo.It("should panic on NewStore of a client.Object", func() {
		Expect(func() { NewStore[string, *v1.NodeClaim, struct{}, struct{}]() }).
			To(PanicWith(ContainSubstring("a client.Object")))
		Expect(func() { NewStore[string, client.Object, struct{}, struct{}]() }).
			To(PanicWith(ContainSubstring("a client.Object")))
	})
})

// deletionOf and nominationOf are the tests' intent fields.
func deletionOf(i *nodeClaimIntent) *Intended[bool]   { return &i.Deletion }
func nominationOf(i *nodeClaimIntent) *Intended[bool] { return &i.Nomination }

// write writes value to key's field through h, as a Get, a change and an Update, as the field's holder does, and
// returns what Update returns.
func write[K comparable, O, D, V any](s *Store[K, O, D, nodeClaimIntent], h *Intent[K, O, D, nodeClaimIntent, V], field func(*nodeClaimIntent) *Intended[V],
	key K, value Intended[V]) error {
	e, _ := s.Get(key)
	*field(&e.Intent) = value
	return h.Update(key, &e)
}

var _ = ginkgo.Describe("Intent", func() {
	ginkgo.It("should write with Update, clear with the zero value, and drop with its entry", func() {
		nodeClaims := newNodeClaims()
		deletion := testIntent(nodeClaims, deletionOf)
		key := types.NamespacedName{Name: "a"}
		mark := func(marked bool) error {
			return write(nodeClaims, deletion, deletionOf, key, Intended[bool]{Value: marked})
		}
		Expect(apierrors.IsNotFound(mark(true))).To(BeTrue(), "an Update of an entry that doesn't exist, want NotFound")
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(mark(true)).To(Succeed(), "an Update of an entry that exists")
		e, _ := nodeClaims.Get(key)
		Expect(e.Intent.Deletion.Value).To(BeTrue(), "the entry's intent once written")
		Expect(mark(false)).To(Succeed())
		Expect(heldAt(nodeClaims, key, deletionOf)).To(BeFalse(), "the intent once written to its zero value")
		Expect(mark(true)).To(Succeed())
		recreated := nodeClaim("a", "x", 2, "2")
		recreated.UID = "a-2"
		put(nodeClaims, recreated)
		Expect(heldAt(nodeClaims, key, deletionOf)).To(BeFalse(), "the intent once a new object replaced its object under the name")
		Expect(mark(true)).To(Succeed())
		remove(nodeClaims, key)
		put(nodeClaims, nodeClaim("a", "x", 3, "2"))
		e, _ = nodeClaims.Get(key)
		Expect(e.Intent.Deletion.Value).To(BeFalse(), "the intent outlived its entry")
	})
	ginkgo.Context("Update", func() {
		var nodeClaims *nodeClaimStore
		var deletion, nomination *Intent[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent, bool]
		key := types.NamespacedName{Name: "a"}
		ginkgo.BeforeEach(func() {
			nodeClaims = newNodeClaims()
			deletion = testIntent(nodeClaims, deletionOf)
			nomination = testIntent(nodeClaims, nominationOf)
			put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		})
		ginkgo.It("should write only its own field", func() {
			e, _ := nodeClaims.Get(key)
			e.Intent.Deletion.Value, e.Intent.Nomination.Value = true, true
			e.Object.Labels[v1.NodePoolLabelKey] = "changed"
			Expect(deletion.Update(key, &e)).To(Succeed())
			got, _ := nodeClaims.Get(key)
			Expect(got.Intent.Deletion.Value).To(BeTrue(), "the field the handle writes")
			Expect(got.Intent.Nomination.Value).To(BeFalse(), "another handle's field, want it unwritten")
			Expect(got.Object.Labels[v1.NodePoolLabelKey]).To(Equal("x"), "the object, want it unwritten")
		})
		ginkgo.It("should write the committed entry back, so the caller can Update again from it", func() {
			e, _ := nodeClaims.Get(key)
			e.Intent.Nomination.Value = true
			Expect(nomination.Update(key, &e)).To(Succeed())
			e.Intent.Deletion.Value = true
			Expect(deletion.Update(key, &e)).To(Succeed(), "an Update from the entry the last one wrote back")
			Expect(e.Intent.Nomination.Value).To(BeTrue(), "the written-back Intent, want the nomination committed")
			Expect(e.Intent.Deletion.Value).To(BeTrue(), "the written-back Intent, want the deletion committed")
			e.Intent.Deletion.Value = false
			Expect(deletion.Update(key, &e)).To(Succeed(), "a second Update of the field from the written-back entry")
			Expect(heldAt(nodeClaims, key, deletionOf)).To(BeFalse())
		})
		ginkgo.It("should conflict on a new resourceVersion or UID of the object", func() {
			e, _ := nodeClaims.Get(key)
			put(nodeClaims, nodeClaim("a", "x", 2, "2"))
			e.Intent.Deletion.Value = true
			Expect(apierrors.IsConflict(deletion.Update(key, &e))).To(BeTrue(), "an Update across a new resourceVersion, want Conflict")
			Expect(heldAt(nodeClaims, key, deletionOf)).To(BeFalse(), "a conflicting Update wrote")

			e, _ = nodeClaims.Get(key)
			recreated := nodeClaim("a", "x", 3, "2")
			recreated.UID = "a-2"
			put(nodeClaims, recreated)
			e.Intent.Deletion.Value = true
			Expect(apierrors.IsConflict(deletion.Update(key, &e))).To(BeTrue(), "an Update across a new UID, want Conflict")
		})
		ginkgo.It("should not conflict on the informer's copy of the version it read", func() {
			e, _ := nodeClaims.Get(key)
			put(nodeClaims, nodeClaim("a", "x", 1, "2"))
			e.Intent.Deletion.Value = true
			Expect(deletion.Update(key, &e)).To(Succeed(), "the same resourceVersion under a new pointer")
		})
		ginkgo.It("should conflict on another write of the same field", func() {
			e, _ := nodeClaims.Get(key)
			Expect(write(nodeClaims, deletion, deletionOf, key, Intended[bool]{Value: true})).To(Succeed())
			e.Intent.Deletion.Value = false
			Expect(apierrors.IsConflict(deletion.Update(key, &e))).To(BeTrue(), "an Update across another write of its field, want Conflict")
			Expect(heldAt(nodeClaims, key, deletionOf)).To(BeTrue(), "a conflicting Update wrote")
		})
		ginkgo.It("should not conflict on another intent field's write", func() {
			e, _ := nodeClaims.Get(key)
			Expect(write(nodeClaims, nomination, nominationOf, key, Intended[bool]{Value: true})).To(Succeed())
			e.Intent.Deletion.Value = true
			Expect(deletion.Update(key, &e)).To(Succeed())
			Expect(e.Intent.Nomination.Value).To(BeTrue(), "the written-back Intent, want the other field's write kept")
		})
		ginkgo.It("should not conflict on a Derived change", func() {
			pools := NewStore[string, string, poolFields, nodeClaimIntent]()
			Derive(nodeClaims.Reader, pools, poolOf, usageOf, usageField)
			poolDeletion := testIntent(pools, deletionOf)
			e, ok := pools.Get("x")
			Expect(ok).To(BeTrue())
			put(nodeClaims, nodeClaim("b", "x", 2, "4"))
			Expect(fields(pools, "x").CPU).To(Equal(int64(6)), "the Derived change")
			e.Intent.Deletion.Value = true
			Expect(poolDeletion.Update("x", &e)).To(Succeed(), "an Update across a Derived change")
			Expect(e.Derived.CPU).To(Equal(int64(6)), "the written-back Derived, want the committed one")
		})
		ginkgo.It("should conflict on a new object in a fed store, and not on the same one fed again", func() {
			names := NewStore[string, string, struct{}, nodeClaimIntent]()
			fedDeletion := testIntent(names, deletionOf)
			names.Feed("x", "x")
			e, _ := names.Get("x")
			names.Feed("x", "x")
			e.Intent.Deletion.Value = true
			Expect(fedDeletion.Update("x", &e)).To(Succeed(), "an Update across the same object fed again")
			names.Feed("x", "y")
			e.Intent.Deletion.Value = false
			Expect(apierrors.IsConflict(fedDeletion.Update("x", &e))).To(BeTrue(), "an Update across a new object, want Conflict")
		})
		ginkgo.It("should return NotFound once the entry's removed", func() {
			e, _ := nodeClaims.Get(key)
			remove(nodeClaims, key)
			e.Intent.Deletion.Value = true
			Expect(apierrors.IsNotFound(deletion.Update(key, &e))).To(BeTrue())
			put(nodeClaims, nodeClaim("a", "x", 2, "2"))
			Expect(apierrors.IsConflict(deletion.Update(key, &e))).To(BeTrue(), "an Update of the object that went, once one is back under its name")
		})
	})
	// lapsingNominations returns a store on a fake clock holding "a", its nomination intent, and the number of lapses of
	// a nomination the store notified.
	lapsingNominations := func(clk realclock.Clock) (*nodeClaimStore, *Intent[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent, bool], func() int) {
		nodeClaims := objectStore[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent](WithClock(clk))
		nomination := testIntent(nodeClaims, nominationOf)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		var mu sync.Mutex
		var lapsed int
		nodeClaims.Subscribe(func(c Change[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent]) {
			if c.Old.Intent.Nomination.Value && !c.New.Intent.Nomination.Value {
				mu.Lock()
				defer mu.Unlock()
				lapsed++
			}
		})
		return nodeClaims, nomination, func() int { mu.Lock(); defer mu.Unlock(); return lapsed }
	}
	// nominate writes key's nomination to lapse ttl from now on clk.
	nominate := func(nodeClaims *nodeClaimStore, nomination *Intent[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent, bool],
		clk realclock.Clock, key types.NamespacedName, ttl time.Duration) {
		ginkgo.GinkgoHelper()
		Expect(write(nodeClaims, nomination, nominationOf, key, Intended[bool]{Value: true, Until: clk.Now().Add(ttl)})).To(Succeed())
	}
	ginkgo.It("should lapse a value at its Until on the store's clock, zero it and notify the lapse", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		Expect(clk.Waiters()).To(Equal(1), "the lapse timer doesn't wait on the store's clock")
		clk.Step(59 * time.Second)
		Expect(lapsed()).To(BeZero(), "lapsed before its Until")
		Expect(heldAt(nodeClaims, key, nominationOf)).To(BeTrue(), "a nomination before its Until")
		clk.Step(time.Second)
		Expect(lapsed()).To(Equal(1), "the lapse didn't notify")
		e, _ := nodeClaims.Get(key)
		Expect(e.Intent.Nomination).To(BeZero(), "the lapsed intent is still in the entry")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once nothing can lapse")
	})
	ginkgo.It("should read a value as lapsed with At from its Until, before the store zeroes it", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		// A closed store zeroes nothing, which stands for the store zeroing the value late.
		nodeClaims.Close()
		clk.Step(time.Minute)
		e, _ := nodeClaims.Get(key)
		Expect(e.Intent.Nomination.Value).To(BeTrue(), "the store zeroed the value once closed")
		_, ok := e.Intent.Nomination.At(clk.Now())
		Expect(ok).To(BeFalse(), "At read a value past its Until as held")
		Expect(lapsed()).To(BeZero())
	})
	ginkgo.It("should make an Update read before a lapse conflict", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		stale, _ := nodeClaims.Get(key)
		clk.Step(time.Minute)
		Expect(lapsed()).To(Equal(1))
		stale.Intent.Nomination.Until = clk.Now().Add(time.Minute)
		Expect(apierrors.IsConflict(nomination.Update(key, &stale))).To(BeTrue(), "an Update read before the lapse, want Conflict")
	})
	ginkgo.It("should re-arm at the new Until when a value is written again", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		clk.Step(30 * time.Second)
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		Expect(clk.Waiters()).To(Equal(1), "want one timer, at the new Until")
		clk.Step(45 * time.Second)
		Expect(lapsed()).To(BeZero(), "lapsed at the first Until once written again")
		Expect(heldAt(nodeClaims, key, nominationOf)).To(BeTrue(), "a nomination extended before it lapsed")
		clk.Step(15 * time.Second)
		Expect(lapsed()).To(Equal(1), "the extended lapse didn't notify")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once nothing can lapse")
	})
	ginkgo.It("should keep one timer per store, at the earliest Until, and lapse each value in turn", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		deletion := testIntent(nodeClaims, deletionOf)
		put(nodeClaims, nodeClaim("b", "x", 2, "2"))
		a, b := types.NamespacedName{Name: "a"}, types.NamespacedName{Name: "b"}
		nominate(nodeClaims, nomination, clk, b, 2*time.Minute)
		nominate(nodeClaims, nomination, clk, a, time.Minute)
		Expect(write(nodeClaims, deletion, deletionOf, a, Intended[bool]{Value: true, Until: clk.Now().Add(3 * time.Minute)})).To(Succeed())
		Expect(clk.Waiters()).To(Equal(1), "want one timer for the store's three deadlines")
		clk.Step(time.Minute)
		Expect(lapsed()).To(Equal(1), "a's nomination didn't lapse")
		Expect(heldAt(nodeClaims, b, nominationOf)).To(BeTrue(), "b's nomination lapsed at a's Until")
		Expect(heldAt(nodeClaims, a, deletionOf)).To(BeTrue(), "a's deletion lapsed with its nomination")
		// The fake clock fires a timer under its own lock, so the store re-arms at the next Until on a goroutine.
		Eventually(clk.Waiters).Should(Equal(1), "didn't re-arm at the next Until")
		clk.Step(time.Minute)
		Expect(lapsed()).To(Equal(2), "b's nomination didn't lapse")
		Eventually(clk.Waiters).Should(Equal(1), "didn't re-arm at the last Until")
		clk.Step(time.Minute)
		Expect(heldAt(nodeClaims, a, deletionOf)).To(BeFalse(), "a's deletion didn't lapse")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once nothing can lapse")
	})
	ginkgo.It("should stop its lapse timer once a value's cleared, or once its entry drops", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		Expect(clk.HasWaiters()).To(BeTrue(), "didn't arm a timer for the lapse")
		Expect(write(nodeClaims, nomination, nominationOf, key, Intended[bool]{})).To(Succeed())
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the intent cleared")

		nominate(nodeClaims, nomination, clk, key, time.Minute)
		remove(nodeClaims, key)
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the entry dropped")
		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		Expect(clk.Waiters()).To(Equal(1), "armed a timer per lapse")
		dropped := lapsed()
		clk.Step(time.Minute)
		Expect(lapsed()).To(Equal(dropped+1), "the lapse after the entry dropped didn't notify")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once nothing can lapse")
	})
	ginkgo.It("should stop its lapse timer on Close", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims, nomination, lapsed := lapsingNominations(clk)
		key := types.NamespacedName{Name: "a"}
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		nodeClaims.Close()
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once closed")
		nominate(nodeClaims, nomination, clk, key, time.Minute)
		Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer once closed")
		clk.Step(time.Minute)
		Expect(lapsed()).To(BeZero(), "lapsed once closed")
	})
})

var _ = ginkgo.Describe("Derive", func() {
	ginkgo.It("should move contributions between keys", func() {
		nodeClaims, s, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "x", 2, "4"))
		Expect(fields(s, "x")).To(cpuAndCount(6, 2), "x, want 6 cpu over 2 NodeClaims")
		put(nodeClaims, nodeClaim("a", "y", 3, "2"))
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "x after a moved")
		Expect(fields(s, "y")).To(cpuAndCount(2, 1), "y after a moved")
		put(nodeClaims, nodeClaim("a", "", 4, "2"))
		_, ok := s.Get("y")
		Expect(ok).To(BeFalse(), "y still has fields once its only NodeClaim stopped contributing")
	})
	ginkgo.It("should follow a synthetic store", func() {
		nodeClaims, s, _ := newStores()
		total := NewStore[string, string, clusterFields, struct{}]()
		Derive(s.Reader, total, func(string, Entry[string, poolFields, struct{}]) string { return "all" },
			func(_ string, e Entry[string, poolFields, struct{}]) poolCPU { return poolCPU(e.Derived.CPU) }, cpuField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "y", 2, "4"))
		put(nodeClaims, nodeClaim("a", "x", 3, "8"))
		Expect(fields(total, "all").CPU).To(Equal(int64(12)), "total cpu")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		_, ok := total.Get("all")
		Expect(ok).To(BeFalse(), "total still has fields once nothing contributes")
	})
	ginkgo.It("should apply what its source held before it", func() {
		nodeClaims := newNodeClaims()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		s := newPools()
		Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
		Expect(fields(s, "x")).To(cpuAndCount(2, 1), "x, want the NodeClaim the source held before Derive")
	})
	ginkgo.It("should converge under concurrent changes", func() {
		nodeClaims, s, _ := newStores()
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Go(func() {
				for i := range 1000 {
					put(nodeClaims, nodeClaim(fmt.Sprintf("nc-%d", i%50), fmt.Sprintf("pool-%d", (i+w)%3), uint64(i*4+w+1), "1")) //nolint:gosec
				}
			})
		}
		wg.Wait()
		total, cpu := 0, int64(0)
		for i := range 3 {
			f := fields(s, fmt.Sprintf("pool-%d", i))
			total += f.Count
			cpu += f.CPU
		}
		Expect(total).To(Equal(50), "NodeClaims the NodePools count, want each of the 50 counted once")
		Expect(cpu).To(Equal(int64(50)), "cpu the NodePools count, want each of the 50 counted once")
	})
	ginkgo.It("should recompute a contribution that reads another store on a touch", func() {
		nodeClaims, s := newNodeClaims(), newPools()
		cpu := int64(2)
		Derive(nodeClaims.Reader, s, poolOf, func(types.NamespacedName, nodeClaimEntry) usage { return usage{CPU: cpu, Count: 1} }, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		cpu = 6
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		Expect(fields(s, "x").CPU).To(Equal(int64(2)), "x's cpu after observing the version it holds")
		nodeClaims.s.touch(types.NamespacedName{Name: "a"}, nil)
		Expect(fields(s, "x")).To(cpuAndCount(6, 1), "x after a touch, want the recomputed cpu")
	})
	ginkgo.It("should dispatch Update, removing with the zero contribution", func() {
		nodeClaims := newNodeClaims()
		s := NewStore[string, string, dispatchFields, struct{}]()
		Derive(nodeClaims.Reader, s, poolOf, func(_ types.NamespacedName, e nodeClaimEntry) counted {
			return counted{Name: e.Object.Name, CPU: e.Object.Status.Capacity.Cpu().Value()}
		}, dispatchesField)
		var notes int
		s.Subscribe(func(Change[string, string, dispatchFields, struct{}]) { notes++ })
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(fields(s, "x").dispatches).To(Equal(dispatches{Updates: 1, CPU: 2}), "x for a new object, want one Update")
		put(nodeClaims, nodeClaim("a", "x", 2, "4"))
		Expect(fields(s, "x").dispatches).To(Equal(dispatches{Updates: 2, CPU: 4}), "x once its contribution changed, want a second Update")
		before := notes
		put(nodeClaims, nodeClaim("a", "x", 3, "4"))
		Expect(fields(s, "x").dispatches).To(Equal(dispatches{Updates: 2, CPU: 4}), "x for an equal contribution, want no call")
		Expect(notes).To(Equal(before), "notes for an equal contribution, want none")
		put(nodeClaims, nodeClaim("a", "y", 4, "4"))
		Expect(fields(s, "y").dispatches).To(Equal(dispatches{Updates: 1, CPU: 4}), "y after a moved, want an Update")
		put(nodeClaims, nodeClaim("b", "x", 5, "1"))
		Expect(fields(s, "x").dispatches).To(Equal(dispatches{Updates: 1, CPU: 1}), "x once a left and b arrived: a's removal dropped the entry, b's Update rebuilt it")
		put(nodeClaims, nodeClaim("a", "", 6, "4"))
		_, ok := s.Get("y")
		Expect(ok).To(BeFalse(), "y once a's key became zero, want its removal to drop it")
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		_, ok = s.Get("x")
		Expect(ok).To(BeFalse(), "x once b was forgotten twice")
	})
	ginkgo.It("should leave nothing behind in its target once removed", func() {
		nodeClaims, s, _ := newStores()
		for range 10 {
			d := Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
			_, _, ok := d.Reserve(types.NamespacedName{Name: "h"}, []string{"x"}, func(usage, bool) usage { return usage{CPU: 1, Count: 1} },
				time.Minute, nil, func(string, Entry[string, poolFields, struct{}]) bool { return true })
			Expect(ok).To(BeTrue())
			d.Remove()
		}
		s.s.mu.Lock()
		defer s.s.mu.Unlock()
		Expect(s.s.sources).To(HaveLen(1), "sources once ten Derives were built and removed, want only the one that stays")
	})
	// A source key deleted while a late Derive's sweep computes its contribution: the derived store reports unsynced
	// until the sweep ends and doesn't resurrect the deleted key from the sweep's stale read.
	ginkgo.It("should stay unsynced during its sweep and drop a key deleted during it", func() {
		nodeClaims := newNodeClaims()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "x", 2, "4"))
		s := newPools()
		deleted, syncedDuringSweep := false, false
		Derive(nodeClaims.Reader, s, poolOf, func(k types.NamespacedName, e nodeClaimEntry) usage {
			syncedDuringSweep = syncedDuringSweep || s.Synced()
			if k.Name == "a" && !deleted {
				deleted = true
				remove(nodeClaims, types.NamespacedName{Name: "a"})
			}
			return usageOf(k, e)
		}, usageField)
		Expect(syncedDuringSweep).To(BeFalse(), "the derived store reported synced before its sweep finished")
		Expect(s.Synced()).To(BeTrue(), "the derived store isn't synced once its sweep finished over a synced source")
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "x, want only b's 4 cpu: a was deleted while the sweep computed it")
	})
})

var _ = ginkgo.Describe("Close", func() {
	ginkgo.It("should stop following the source, the Derives into the store and its timers, and leave its entries", func() {
		clk := clock.NewFakeClock(time.Now())
		nodeClaims := objectStore[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent](WithClock(clk))
		s := NewStore[string, string, poolFields, struct{}](WithClock(clk))
		derivation := Derive(nodeClaims.Reader, s, poolOf, usageOf, usageField)
		hold := func() {
			ginkgo.GinkgoHelper()
			_, _, ok := derivation.Reserve(types.NamespacedName{Name: "h"}, []string{"x"}, func(usage, bool) usage { return usage{CPU: 1, Count: 1} },
				time.Minute, nil, func(string, Entry[string, poolFields, struct{}]) bool { return true })
			Expect(ok).To(BeTrue())
		}
		nomination := testIntent(nodeClaims, nominationOf)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(write(nodeClaims, nomination, nominationOf, types.NamespacedName{Name: "a"}, Intended[bool]{Value: true, Until: clk.Now().Add(time.Minute)})).To(Succeed())
		hold()
		Expect(clk.Waiters()).To(Equal(2), "want the lapse timer and the hold's expiry timer")

		nodeClaims.Close()
		s.Close()
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer on the clock once closed")
		put(nodeClaims, nodeClaim("b", "x", 2, "4"))
		_, ok := nodeClaims.Get(types.NamespacedName{Name: "b"})
		Expect(ok).To(BeFalse(), "followed its source once closed")
		Expect(fields(s, "x")).To(cpuAndCount(3, 2), "want what the Derive and the hold counted when it closed")
		Expect(write(nodeClaims, nomination, nominationOf, types.NamespacedName{Name: "a"}, Intended[bool]{Value: true, Until: clk.Now().Add(time.Minute)})).To(Succeed())
		hold()
		Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer once closed")
		nodeClaims.Close()
		s.Close()
	})
	ginkgo.It("should stop the Reads of each Derive into the store", func() {
		pods, pvcs, nodes, _, _ := volumeStores()
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		pvcs.Feed(pvc("x"), 2)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 2, Count: 1}}}))
		nodes.Close()
		pvcs.Feed(pvc("x"), 5)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 2, Count: 1}}}), "once closed, want no recompute")
	})
	ginkgo.It("should drop every subscriber, so a Derive from it into another store stops updating", func() {
		cpus, s := NewStore[string, int64, struct{}, struct{}](), newPools()
		Derive(cpus.Reader, s, func(string, Entry[int64, struct{}, struct{}]) string { return "x" },
			func(_ string, e Entry[int64, struct{}, struct{}]) Count { return Count(e.Object) },
			func(f *poolFields) *int { return &f.Count })
		var notes int
		note := func(Change[string, int64, struct{}, struct{}]) { notes++ }
		cpus.Subscribe(note)
		cpus.Feed("a", 2)
		Expect(fields(s, "x").Count).To(Equal(2))
		Expect(notes).To(Equal(1))

		cpus.Close()
		cpus.Subscribe(note)
		cpus.s.mu.Lock()
		Expect(cpus.s.subscribers).To(BeEmpty(), "subscribers of the closed store, once subscribed to")
		cpus.s.mu.Unlock()
		cpus.Feed("a", 5)
		Expect(fields(s, "x").Count).To(Equal(2), "x once its source closed, want what it held")
		Expect(notes).To(Equal(1), "notes once the store closed, want none")
	})
})

var _ = ginkgo.Describe("ObjectStore relist", func() {
	ginkgo.It("should heal the events it missed for a key", func() {
		nodeClaims, s, usage := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "x", 2, "4"))
		put(nodeClaims, nodeClaim("z", "y", 3, "1"))
		relist(nodeClaims, []*v1.NodeClaim{nodeClaim("b", "x", 2, "4"), nodeClaim("c", "x", 3, "8")}, sourcesOf(usage, "x"))
		Expect(fields(s, "x")).To(cpuAndCount(12, 2), "x, want b's 4 and c's 8 cpu once a is left out of the listing")
		relist(nodeClaims, []*v1.NodeClaim(nil), sourcesOf(usage, "x"))
		_, ok := s.Get("x")
		Expect(ok).To(BeFalse(), "x still has fields once the listing is empty")
		Expect(fields(s, "y").Count).To(Equal(1), "y, want z, which is out of the relist's scope")
	})
})

var _ = ginkgo.Describe("Reader", func() {
	ginkgo.It("should deep-copy the Intent unless UnsafeDisableDeepCopy", func() {
		type labelsIntent struct{ Labels Intended[map[string]string] }
		names := NewStore[string, string, struct{}, labelsIntent]()
		labels := testIntent(names, func(i *labelsIntent) *Intended[map[string]string] { return &i.Labels })
		names.Feed("x", "x")
		e, _ := names.Get("x")
		e.Intent.Labels.Value = map[string]string{"a": "1"}
		Expect(labels.Update("x", &e)).To(Succeed())
		e.Intent.Labels.Value["a"] = "changed by the writer after its Update"
		got, _ := names.Get("x")
		got.Intent.Labels.Value["a"] = "changed by a reader"
		for _, e := range names.List() {
			e.Intent.Labels.Value["a"] = "changed by a List"
		}
		Expect(lo.Must(names.Get("x", client.UnsafeDisableDeepCopy)).Intent.Labels.Value).To(Equal(map[string]string{"a": "1"}), "a copy's change reached the store")
		held, _ := names.Get("x", client.UnsafeDisableDeepCopy)
		again, _ := names.Get("x", client.UnsafeDisableDeepCopy)
		Expect(fmt.Sprintf("%p", again.Intent.Labels.Value)).To(Equal(fmt.Sprintf("%p", held.Intent.Labels.Value)), "Get with UnsafeDisableDeepCopy, want the store's own Intent")
		Expect(fmt.Sprintf("%p", lo.Must(names.Get("x")).Intent.Labels.Value)).ToNot(Equal(fmt.Sprintf("%p", held.Intent.Labels.Value)), "Get, want a copy")
	})
	ginkgo.It("should deep-copy the object unless UnsafeDisableDeepCopy", func() {
		nodeClaims := newNodeClaims()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "y", 2, "2"))
		deletion := testIntent(nodeClaims, deletionOf)
		key := types.NamespacedName{Name: "a"}
		Expect(write(nodeClaims, deletion, deletionOf, key, Intended[bool]{Value: true})).To(Succeed())
		held, _ := nodeClaims.Get(key, client.UnsafeDisableDeepCopy)
		got, ok := nodeClaims.Get(key)
		Expect(ok).To(BeTrue())
		Expect(got.Object).ToNot(BeIdenticalTo(held.Object), "Get, want a copy of a")
		Expect(got.Object).To(Equal(held.Object), "Get, want a copy equal to a")
		Expect(got.Intent.Deletion.Value).To(BeTrue(), "Get, want a with its intent")
		got.Object.Labels[v1.NodePoolLabelKey] = "changed"
		again, _ := nodeClaims.Get(key, client.UnsafeDisableDeepCopy)
		Expect(again.Object).To(BeIdenticalTo(held.Object), "Get with UnsafeDisableDeepCopy, want the store's own object")
		Expect(again.Object.Labels[v1.NodePoolLabelKey]).To(Equal("x"), "changing a copy changed the store's object")

		for k, e := range nodeClaims.List() {
			shared, _ := nodeClaims.Get(k, client.UnsafeDisableDeepCopy)
			Expect(e.Object).ToNot(BeIdenticalTo(shared.Object), "List, want a copy of %s", k)
		}
		for k, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
			shared, _ := nodeClaims.Get(k, client.UnsafeDisableDeepCopy)
			Expect(e.Object).To(BeIdenticalTo(shared.Object), "List with UnsafeDisableDeepCopy copied %s", k)
		}
		var names []string
		for k := range nodeClaims.List(client.MatchingLabels{v1.NodePoolLabelKey: "y"}) {
			names = append(names, k.Name)
		}
		Expect(names).To(Equal([]string{"b"}), "List with a label selector, want only b")

		pool := NewIndex(nodeClaims, func(_ types.NamespacedName, e nodeClaimEntry) []string {
			return []string{e.Object.Labels[v1.NodePoolLabelKey]}
		})
		for _, e := range pool.List("x") {
			Expect(e.Object).ToNot(BeIdenticalTo(held.Object), "an Index's List, want a copy")
		}
		for _, e := range pool.List("x", client.UnsafeDisableDeepCopy) {
			Expect(e.Object).To(BeIdenticalTo(held.Object), "an Index's List with UnsafeDisableDeepCopy copied")
		}
	})
	ginkgo.It("should return a synthetic object without DeepCopy as it is", func() {
		names := NewStore[string, string, struct{}, struct{}]()
		names.Feed("x", "x")
		e, ok := names.Get("x")
		Expect(ok).To(BeTrue())
		Expect(e.Object).To(Equal("x"))
	})
	ginkgo.It("should panic on an option it doesn't take", func() {
		nodeClaims := newNodeClaims()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		list := func(opts ...client.ListOption) func() {
			return func() {
				for range nodeClaims.List(opts...) {
				}
			}
		}
		Expect(list(client.MatchingFields{"status.providerID": "a"})).To(PanicWith(ContainSubstring("MatchingFields")))
		Expect(list(client.InNamespace("default"))).To(PanicWith(ContainSubstring("InNamespace")))
		Expect(list(client.Limit(1))).To(PanicWith(ContainSubstring("Limit")))
		Expect(func() { nodeClaims.Get(types.NamespacedName{Name: "a"}, &client.GetOptions{}) }).To(PanicWith(ContainSubstring("GetOptions")))
		pools := newPools()
		Expect(func() {
			for range pools.List(client.MatchingLabels{"a": "b"}) {
			}
		}).To(PanicWith(ContainSubstring("isn't a metav1.Object")), "a label selector on a store of strings")
	})
})

// holds returns whether an intent handle's Get read a true value that holds.
// heldAt returns whether key's field holds true on the store's clock, read from its entry with At, as a reader reads
// an intent.
func heldAt[K comparable, O, D any](s *Store[K, O, D, nodeClaimIntent], key K, field func(*nodeClaimIntent) *Intended[bool]) bool {
	e, ok := s.Get(key)
	if !ok {
		return false
	}
	v, ok := field(&e.Intent).At(s.s.clock.Now())
	return v && ok
}

// testIntent is NewIntent of a handle named for the tests' errors, which counts no conflicts.
func testIntent[K comparable, O, D, I, V any](s *Store[K, O, D, I], field func(*I) *Intended[V]) *Intent[K, O, D, I, V] {
	return NewIntent(s, field, schema.GroupResource{Resource: "entries"}, "intent", nil)
}

// lazy caches its String in an atomic, as scheduling.Requirement does.
type lazy struct {
	v      string
	cached *atomic.Pointer[string]
}

func (l lazy) String() string {
	if s := l.cached.Load(); s != nil {
		return *s
	}
	s := "lazy:" + l.v
	l.cached.Store(&s)
	return s
}

var _ = ginkgo.Describe("NewStore WithEqual", func() {
	ginkgo.It("should compare a fed object with the one held by its func, not reflection", func() {
		s := NewStore[string, lazy, struct{}, struct{}](WithEqual(func(a, b lazy) bool { return a.v == b.v }))
		ginkgo.DeferCleanup(s.Close)
		var changes atomic.Int32
		ginkgo.DeferCleanup(s.Subscribe(func(Change[string, lazy, struct{}, struct{}]) { changes.Add(1) }))
		held := lazy{v: "a", cached: &atomic.Pointer[string]{}}
		s.Feed("x", held)
		Expect(changes.Load()).To(BeEquivalentTo(1))
		s.Feed("x", lazy{v: "a", cached: &atomic.Pointer[string]{}})
		Expect(changes.Load()).To(BeEquivalentTo(1), "an equal object with another cache, which reflection calls unequal")
		e, _ := s.Get("x", client.UnsafeDisableDeepCopy)
		Expect(e.Object.cached).To(BeIdenticalTo(held.cached), "the held object, kept")
		s.Feed("x", lazy{v: "b", cached: &atomic.Pointer[string]{}})
		Expect(changes.Load()).To(BeEquivalentTo(2))
	})
	ginkgo.It("should feed a shared value while another goroutine prints it, without reading its cache", func() {
		s := NewStore[string, lazy, struct{}, struct{}](WithEqual(func(a, b lazy) bool { return a.v == b.v }))
		ginkgo.DeferCleanup(s.Close)
		// Two equal values with their own caches, fed in turn, so a DeepEqual can't short-circuit on one pointer: it
		// would read the cache of the value held while another goroutine's String writes it.
		shared := []lazy{{v: "a", cached: &atomic.Pointer[string]{}}, {v: "a", cached: &atomic.Pointer[string]{}}}
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Go(func() {
				for i := range 100 {
					v := shared[(g+i)%2]
					v.cached.Store(nil)
					_ = v.String()
					s.Feed("x", v)
				}
			})
		}
		wg.Wait()
	})
	ginkgo.It("should panic on a WithEqual of another type", func() {
		Expect(func() {
			NewStore[string, lazy, struct{}, struct{}](WithEqual(func(a, b string) bool { return a == b }))
		}).To(Panic())
	})
})
