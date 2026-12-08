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
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// testPod is a pod the tests feed: the node it's bound to and the PVCs it mounts, in its namespace.
type testPod struct {
	Node string
	PVCs []string
}

type (
	testPodEntry = Entry[testPod, struct{}, struct{}]
	testPods     = Store[types.NamespacedName, testPod, struct{}, struct{}]
	// testPVCs hold each PVC's size, which a pod's contribution to its node sums.
	testPVCs = Store[types.NamespacedName, int64, struct{}, struct{}]
)

// podIndex indexes pods by the PVCs they mount.
type podIndex = Index[types.NamespacedName, testPod, struct{}, struct{}, types.NamespacedName]

func mountsPVC(k types.NamespacedName, e testPodEntry) []types.NamespacedName {
	values := make([]types.NamespacedName, 0, len(e.Object.PVCs))
	for _, name := range e.Object.PVCs {
		values = append(values, types.NamespacedName{Namespace: k.Namespace, Name: name})
	}
	return values
}

func pod(name string) types.NamespacedName { return types.NamespacedName{Namespace: "ns", Name: name} }

func pvc(name string) types.NamespacedName { return types.NamespacedName{Namespace: "ns", Name: name} }

func newTestPods() (*testPods, *podIndex) {
	pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
	return pods, NewIndex(pods, mountsPVC)
}

// volumeStores returns pods, PVCs, and nodes each pod contributes the size of its PVCs to, read from the PVC store, kept
// current with Reads. recomputes counts each pod's contribution computed.
func volumeStores() (pods *testPods, pvcs *testPVCs, nodes *pools, d *Derivation[types.NamespacedName, string, string, poolFields, struct{}, usage], recomputes *sync.Map) {
	pods = NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
	pvcs, nodes, recomputes = NewStore[types.NamespacedName, int64, struct{}, struct{}](), newPools(), &sync.Map{}
	d = Derive(pods.Reader, nodes, func(_ types.NamespacedName, e testPodEntry) string { return e.Object.Node },
		func(k types.NamespacedName, e testPodEntry) usage {
			n, _ := recomputes.LoadOrStore(k, new(atomic.Int64))
			n.(*atomic.Int64).Add(1)
			return volumeUsage(pvcs, k, e.Object)
		}, usageField, Reads(pvcs.Reader, mountsPVC))
	return pods, pvcs, nodes, d, recomputes
}

func volumeUsage(pvcs *testPVCs, k types.NamespacedName, p testPod) usage {
	u := usage{Count: 1}
	for _, name := range p.PVCs {
		e, _ := pvcs.Get(types.NamespacedName{Namespace: k.Namespace, Name: name})
		u.CPU += e.Object
	}
	return u
}

// keysOf returns the keys of the entries idx lists under v.
func keysOf[K comparable, O, D, I any, V comparable](idx *Index[K, O, D, I, V], v V) []K {
	var keys []K
	for k := range idx.List(v, client.UnsafeDisableDeepCopy) {
		keys = append(keys, k)
	}
	return keys
}

func recomputed(recomputes *sync.Map, k types.NamespacedName) int64 {
	n, ok := recomputes.Load(k)
	if !ok {
		return 0
	}
	return n.(*atomic.Int64).Load()
}

var _ = ginkgo.Describe("Index", func() {
	ginkgo.It("should list what a recount holds as a value's keys grow past a slice's and shrink back, leaving each earlier read as it was", func() {
		r := rand.New(rand.NewPCG(5, 5)) //nolint:gosec // a seeded source makes failures reproducible
		pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
		byPVC := NewIndex(pods, mountsPVC)
		want := sets.New[string]()
		type read struct {
			keys keySet[types.NamespacedName]
			want sets.Set[string]
		}
		var reads []read
		for i := range 4000 {
			// The number of pods mounting "shared" climbs past keySetMax, falls below keySetMin, and climbs again.
			bound := 10 + 150*((i/500)%2)
			name := fmt.Sprint("p", r.IntN(bound+20))
			if r.IntN(2) == 0 && want.Len() < bound {
				pods.Feed(pod(name), testPod{PVCs: []string{"shared"}})
				want.Insert(name)
			} else {
				pods.Feed(pod(name), testPod{})
				want.Delete(name)
			}
			if i%101 == 0 {
				reads = append(reads, read{keys: byPVC.lookup(pod("shared")), want: want.Clone()})
			}
		}
		got := sets.New[string]()
		for k := range byPVC.List(pod("shared")) {
			Expect(got.Has(k.Name)).To(BeFalse(), "listed once")
			got.Insert(k.Name)
		}
		Expect(got).To(Equal(want))
		Expect(byPVC.lookup(pod("shared")).len()).To(Equal(want.Len()))
		for _, rd := range reads {
			held := sets.New[string]()
			for k := range rd.keys.all() {
				held.Insert(k.Name)
			}
			Expect(held).To(Equal(rd.want), "a later write changed keys a reader held")
		}
	})
	ginkgo.It("should follow Feed, an entry moving between values, and its removal", func() {
		pods, mounts := newTestPods()
		pods.Feed(pod("a"), testPod{PVCs: []string{"x", "y"}})
		pods.Feed(pod("b"), testPod{PVCs: []string{"y"}})
		Expect(keysOf(mounts, pvc("x"))).To(ConsistOf(pod("a")))
		Expect(keysOf(mounts, pvc("y"))).To(ConsistOf(pod("a"), pod("b")))
		pods.Feed(pod("a"), testPod{PVCs: []string{"z"}})
		Expect(keysOf(mounts, pvc("x"))).To(BeEmpty(), "x once a moved off it")
		Expect(keysOf(mounts, pvc("y"))).To(ConsistOf(pod("b")), "y once a moved off it")
		Expect(keysOf(mounts, pvc("z"))).To(ConsistOf(pod("a")), "z once a moved onto it")
		pods.Feed(pod("a"), testPod{})
		pods.Feed(pod("b"), testPod{})
		Expect(keysOf(mounts, pvc("y"))).To(BeEmpty(), "y once its pods are removed")
		Expect(keysOf(mounts, pvc("z"))).To(BeEmpty(), "z once its pods are removed")
	})
	ginkgo.It("should index a key once under a value its entry returns twice", func() {
		pods, mounts := newTestPods()
		pods.Feed(pod("a"), testPod{PVCs: []string{"y", "x", "y"}})
		Expect(keysOf(mounts, pvc("y"))).To(Equal([]types.NamespacedName{pod("a")}))
		pods.Feed(pod("a"), testPod{PVCs: []string{"x"}})
		Expect(keysOf(mounts, pvc("y"))).To(BeEmpty(), "y once a's entry no longer returns it")
		Expect(keysOf(mounts, pvc("x"))).To(Equal([]types.NamespacedName{pod("a")}))
	})
	ginkgo.It("should follow an entry with many values, repeated and reordered, as it moves between them", func() {
		pods, mounts := newTestPods()
		names := func(from, to int) []string {
			var out []string
			for i := from; i < to; i++ {
				out = append(out, fmt.Sprintf("v-%d", i))
			}
			return out
		}
		pods.Feed(pod("a"), testPod{PVCs: append(names(0, 100), names(0, 100)...)})
		for _, name := range names(0, 100) {
			Expect(keysOf(mounts, pvc(name))).To(Equal([]types.NamespacedName{pod("a")}), name)
		}
		moved := names(50, 150)
		slices.Reverse(moved)
		pods.Feed(pod("a"), testPod{PVCs: moved})
		for _, name := range names(0, 50) {
			Expect(keysOf(mounts, pvc(name))).To(BeEmpty(), name+" once a moved off it")
		}
		for _, name := range names(50, 150) {
			Expect(keysOf(mounts, pvc(name))).To(Equal([]types.NamespacedName{pod("a")}), name)
		}
		pods.Feed(pod("a"), testPod{})
		for _, name := range names(0, 150) {
			Expect(keysOf(mounts, pvc(name))).To(BeEmpty(), name+" once a is removed")
		}
	})
	ginkgo.It("should List an ordered index's entries in key order as keys come, move and go", func() {
		pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
		mounts := NewOrderedIndex(pods, mountsPVC, func(a, b types.NamespacedName) int { return strings.Compare(a.Name, b.Name) })
		for _, name := range []string{"d", "b", "e", "a", "c"} {
			pods.Feed(pod(name), testPod{PVCs: []string{"x"}})
		}
		Expect(keysOf(mounts, pvc("x"))).To(Equal([]types.NamespacedName{pod("a"), pod("b"), pod("c"), pod("d"), pod("e")}))
		pods.Feed(pod("c"), testPod{PVCs: []string{"y"}})
		pods.Feed(pod("a"), testPod{})
		Expect(keysOf(mounts, pvc("x"))).To(Equal([]types.NamespacedName{pod("b"), pod("d"), pod("e")}), "x once a went and c moved off it")
		pods.Feed(pod("a"), testPod{PVCs: []string{"x"}})
		pods.Feed(pod("c"), testPod{PVCs: []string{"x"}})
		Expect(keysOf(mounts, pvc("x"))).To(Equal([]types.NamespacedName{pod("a"), pod("b"), pod("c"), pod("d"), pod("e")}), "x once a came back and c moved back")
	})
	ginkgo.It("should follow an object store's objects and their removal", func() {
		nodeClaims := newNodeClaims()
		pool := NewIndex(nodeClaims, func(_ types.NamespacedName, e nodeClaimEntry) []string {
			return []string{e.Object.Labels[v1.NodePoolLabelKey]}
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		Expect(keysOf(pool, "x")).To(ConsistOf(types.NamespacedName{Name: "a"}))
		put(nodeClaims, nodeClaim("a", "y", 2, "1"))
		Expect(keysOf(pool, "x")).To(BeEmpty(), "x once a moved to y")
		Expect(keysOf(pool, "y")).To(ConsistOf(types.NamespacedName{Name: "a"}))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(keysOf(pool, "y")).To(BeEmpty(), "y once a is gone")
	})
	ginkgo.It("should follow Derived changes, and drop an entry that stops existing", func() {
		nodeClaims, pools, _ := newStores()
		cpu := NewIndex(pools, func(_ string, e Entry[string, poolFields, struct{}]) []int64 {
			return []int64{e.Derived.CPU}
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(keysOf(cpu, 2)).To(ConsistOf("x"))
		put(nodeClaims, nodeClaim("a", "x", 2, "3"))
		Expect(keysOf(cpu, 2)).To(BeEmpty(), "2 once x's cpu changed")
		Expect(keysOf(cpu, 3)).To(ConsistOf("x"))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(keysOf(cpu, 0)).To(BeEmpty(), "an entry that stopped existing, want it in no value")
		Expect(keysOf(cpu, 3)).To(BeEmpty())
	})
	ginkgo.It("should not index Derived waiting for an object", func() {
		nodeClaims := newNodeClaims()
		nodes := objectStore[types.NamespacedName, *v1.NodeClaim, poolFields, struct{}]()
		cpu := NewIndex(nodes, func(_ types.NamespacedName, e Entry[*v1.NodeClaim, poolFields, struct{}]) []int64 {
			return []int64{e.Derived.CPU}
		})
		Derive(nodeClaims.Reader, nodes, func(types.NamespacedName, nodeClaimEntry) types.NamespacedName {
			return types.NamespacedName{Name: "n"}
		}, usageOf, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(keysOf(cpu, 2)).To(BeEmpty(), "Derived waiting for its object, want it unindexed")
		put(nodes, nodeClaim("n", "x", 1, "0"))
		Expect(keysOf(cpu, 2)).To(ConsistOf(types.NamespacedName{Name: "n"}), "once its object arrives")
	})
	ginkgo.It("should index the entries a store holds when it's added", func() {
		pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
		pods.Feed(pod("a"), testPod{PVCs: []string{"x"}})
		pods.Feed(pod("b"), testPod{PVCs: []string{"x"}})
		pods.Feed(pod("c"), testPod{PVCs: []string{"x"}})
		pods.Feed(pod("c"), testPod{})
		mounts := NewIndex(pods, mountsPVC)
		Expect(keysOf(mounts, pvc("x"))).To(ConsistOf(pod("a"), pod("b")))
		pods.Feed(pod("a"), testPod{})
		Expect(keysOf(mounts, pvc("x"))).To(ConsistOf(pod("b")), "once a is removed")
	})
	ginkgo.It("should List the entries that return a value, filtered by a label selector", func() {
		nodeClaims := newNodeClaims()
		cpu := NewIndex(nodeClaims, func(_ types.NamespacedName, e nodeClaimEntry) []int64 {
			return []int64{e.Object.Status.Capacity.Cpu().Value()}
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		put(nodeClaims, nodeClaim("b", "y", 1, "1"))
		put(nodeClaims, nodeClaim("c", "x", 1, "2"))
		list := func(opts ...client.ListOption) []string {
			var names []string
			for k, e := range cpu.List(1, opts...) {
				Expect(e.Object.Name).To(Equal(k.Name))
				names = append(names, k.Name)
			}
			return names
		}
		Expect(list()).To(ConsistOf("a", "b"))
		Expect(list(client.UnsafeDisableDeepCopy)).To(ConsistOf("a", "b"))
		Expect(list(client.MatchingLabels{v1.NodePoolLabelKey: "x"})).To(ConsistOf("a"))
		Expect(list(client.MatchingLabelsSelector{Selector: labels.SelectorFromSet(labels.Set{v1.NodePoolLabelKey: "y"})},
			client.UnsafeDisableDeepCopy)).To(ConsistOf("b"))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(list()).To(ConsistOf("b"), "once a is gone")
	})
	ginkgo.It("should panic on a List option it doesn't take", func() {
		nodeClaims, pools, _ := newStores()
		byPool := NewIndex(nodeClaims, func(_ types.NamespacedName, e nodeClaimEntry) []string {
			return []string{poolOf(types.NamespacedName{}, e)}
		})
		Expect(func() { byPool.List("x", client.MatchingFields{"pool": "x"}) }).
			To(PanicWith(ContainSubstring("doesn't take a client.MatchingFields")))
		Expect(func() { byPool.List("x", client.InNamespace("ns")) }).To(PanicWith(ContainSubstring("doesn't take a client.InNamespace")))
		byCPU := NewIndex(pools, func(_ string, e Entry[string, poolFields, struct{}]) []int64 { return []int64{e.Derived.CPU} })
		Expect(func() { byCPU.List(1, client.MatchingLabels{"a": "b"}) }).
			To(PanicWith(ContainSubstring("a label selector on a store of string")))
	})
	ginkgo.It("should match a recount under concurrent writers and readers", func() {
		pods, mounts := newTestPods()
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for range 2 {
			wg.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
						for i := range 5 {
							for range mounts.List(pvc(fmt.Sprintf("pvc-%d", i))) {
							}
						}
					}
				}
			})
		}
		var writers sync.WaitGroup
		for w := range 4 {
			writers.Go(func() {
				for i := range 2000 {
					var p testPod
					if (i+w)%7 != 0 {
						p.PVCs = []string{fmt.Sprintf("pvc-%d", (i+w)%5), fmt.Sprintf("pvc-%d", (i*3+w)%5)}
					}
					pods.Feed(pod(fmt.Sprintf("p-%d", i%40)), p)
				}
			})
		}
		writers.Wait()
		close(stop)
		wg.Wait()
		want := map[types.NamespacedName]sets.Set[types.NamespacedName]{}
		for k, e := range pods.List() {
			for _, v := range mountsPVC(k, e) {
				if want[v] == nil {
					want[v] = sets.New[types.NamespacedName]()
				}
				want[v].Insert(k)
			}
		}
		for i := range 5 {
			v := pvc(fmt.Sprintf("pvc-%d", i))
			Expect(keysOf(mounts, v)).To(ConsistOf(want[v].UnsortedList()), "%s's keys, want the recount from List", v)
		}
	})
})

var _ = ginkgo.Describe("Derive Reads", func() {
	ginkgo.It("should recompute exactly the pods that mount a PVC that changed", func() {
		pods, pvcs, nodes, _, recomputes := volumeStores()
		pvcs.Feed(pvc("x"), 2)
		pvcs.Feed(pvc("y"), 3)
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		pods.Feed(pod("b"), testPod{Node: "n", PVCs: []string{"x", "y"}})
		pods.Feed(pod("c"), testPod{Node: "m", PVCs: []string{"y"}})
		pods.Feed(pod("d"), testPod{Node: "m"})
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 7, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 3, Count: 2}}}))
		before := map[string]int64{}
		for _, name := range []string{"a", "b", "c", "d"} {
			before[name] = recomputed(recomputes, pod(name))
		}
		pvcs.Feed(pvc("x"), 5)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 13, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 3, Count: 2}}}), "once x grew")
		for name, want := range map[string]int64{"a": 1, "b": 1, "c": 0, "d": 0} {
			Expect(recomputed(recomputes, pod(name))-before[name]).To(Equal(want), "%s's recomputes on x's change", name)
		}
		pvcs.Feed(pvc("y"), 0)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 10, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 0, Count: 2}}}), "once y is gone")
		pvcs.Feed(pvc("y"), 1)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 11, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 1, Count: 2}}}), "once y is back")
	})
	ginkgo.It("should follow an of that reads a store the Derive Reads to the keys it moves to, re-running only the Derive's Reads", func() {
		// Each pod mounts the PVC its claim in claims names, so the of of the Reads of pvcs reads claims.
		pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
		claims, pvcs, nodes := NewStore[types.NamespacedName, string, struct{}, struct{}](), NewStore[types.NamespacedName, int64, struct{}, struct{}](), newPools()
		claimed := func(k types.NamespacedName) []types.NamespacedName {
			e, ok := claims.Get(k)
			if !ok {
				return nil
			}
			return []types.NamespacedName{pvc(e.Object)}
		}
		var other atomic.Int64
		NewIndex(pods, func(types.NamespacedName, testPodEntry) []string { other.Add(1); return nil })
		Derive(pods.Reader, nodes, func(_ types.NamespacedName, e testPodEntry) string { return e.Object.Node },
			func(k types.NamespacedName, _ testPodEntry) usage {
				u := usage{Count: 1}
				for _, key := range claimed(k) {
					e, _ := pvcs.Get(key)
					u.CPU = e.Object
				}
				return u
			}, usageField,
			Reads(pvcs.Reader, func(k types.NamespacedName, _ testPodEntry) []types.NamespacedName { return claimed(k) }),
			Reads(claims.Reader, func(k types.NamespacedName, _ testPodEntry) []types.NamespacedName { return []types.NamespacedName{k} }))
		pvcs.Feed(pvc("x"), 2)
		pvcs.Feed(pvc("y"), 3)
		claims.Feed(pod("a"), "x")
		pods.Feed(pod("a"), testPod{Node: "n"})
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 2, Count: 1}}}), "a, mounting x")
		indexed := other.Load()
		claims.Feed(pod("a"), "y")
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 3, Count: 1}}}), "once a's claim moved to y")
		pvcs.Feed(pvc("y"), 7)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 7, Count: 1}}}), "once y, which a moved to, grew")
		pvcs.Feed(pvc("x"), 11)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 7, Count: 1}}}), "once x, which a left, grew")
		Expect(other.Load()).To(Equal(indexed), "the runs of an index of the pods no Reads registered, want none on a touch")
	})
	ginkgo.It("should not commit a recompute that read the dependency from before it changed", func() {
		pods, pvcs, nodes, d, _ := volumeStores()
		pvcs.Feed(pvc("x"), 2)
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		commit := staleRead(d, pod("a"))
		pvcs.Feed(pvc("x"), 6)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 6, Count: 1}}}), "the recompute the dependency's change triggers")
		Expect(commit()).To(BeFalse(), "a commit that read the dependency before it changed, want it refused")
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 6, Count: 1}}}), "want the recompute from the new dependency to hold")
	})
	ginkgo.It("should do nothing on a change of a key no entry indexes", func() {
		pods, pvcs, nodes, _, recomputes := volumeStores()
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		before := recomputed(recomputes, pod("a"))
		var changes atomic.Int64
		pods.Subscribe(func(Change[types.NamespacedName, testPod, struct{}, struct{}]) { changes.Add(1) })
		pvcs.Feed(pvc("other"), 4)
		pvcs.Feed(types.NamespacedName{Namespace: "elsewhere", Name: "x"}, 4)
		Expect(recomputed(recomputes, pod("a"))).To(Equal(before), "a's recomputes")
		Expect(changes.Load()).To(BeZero(), "the pods' notifications")
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 0, Count: 1}}}))
	})
	ginkgo.It("should stop with its Derivation, and leave no index on the source once removed", func() {
		pods, pvcs, nodes, d, _ := volumeStores()
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		pvcs.Feed(pvc("x"), 2)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 2, Count: 1}}}))
		d.stop()
		pvcs.Feed(pvc("x"), 5)
		Expect(pooled(nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 2, Count: 1}}}), "once stopped, want no recompute")
		d.Remove()
		pods.s.mu.Lock()
		defer pods.s.mu.Unlock()
		Expect(pods.s.indexes).To(BeEmpty(), "the source's indexes once the Derivation is removed")
	})
	ginkgo.It("should panic with FromObject, and on a FromObject of an object that isn't comparable", func() {
		pods, pvcs, nodes, _, _ := volumeStores()
		key := func(_ types.NamespacedName, e testPodEntry) string { return e.Object.Node }
		value := func(types.NamespacedName, testPodEntry) usage { return usage{} }
		Expect(func() {
			Derive(pods.Reader, nodes, key, value, usageField, FromObject(), Reads(pvcs.Reader, mountsPVC))
		}).
			To(PanicWith(ContainSubstring("FromObject and Reads")))
		Expect(func() { Derive(pods.Reader, nodes, key, value, usageField, FromObject()) }).To(PanicWith(ContainSubstring("isn't comparable")))
	})
	ginkgo.It("should converge on a recount under concurrent dependency and target churn", func() {
		pods, pvcs, nodes, _, _ := volumeStores()
		var wg sync.WaitGroup
		for w := range 3 {
			wg.Go(func() {
				for i := range 2000 {
					var p testPod
					if (i+w)%9 != 0 {
						p = testPod{Node: fmt.Sprintf("n-%d", (i+w)%3), PVCs: []string{fmt.Sprintf("pvc-%d", (i+w)%6), fmt.Sprintf("pvc-%d", (i*5+w)%6)}}
					}
					pods.Feed(pod(fmt.Sprintf("p-%d", i%30)), p)
				}
			})
		}
		for w := range 3 {
			wg.Go(func() {
				for i := range 2000 {
					pvcs.Feed(pvc(fmt.Sprintf("pvc-%d", (i+w)%6)), int64((i*7+w)%4)) //nolint:gosec
				}
			})
		}
		wg.Wait()
		want := map[string]poolFields{}
		for k, e := range pods.List() {
			u := volumeUsage(pvcs, k, e.Object)
			f := want[e.Object.Node]
			f.CPU += u.CPU
			f.Count += u.Count
			want[e.Object.Node] = f
		}
		Expect(pooled(nodes)).To(Equal(want), "the nodes' fields, want the recount from the pods and PVCs")
	})
})
