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

// bigTile is the tile of a NodePool's fields an index reads: whether it uses 3 cpu or more.
type bigTile struct{ big bool }

func (t bigTile) Equal(o bigTile) bool { return t == o }

func pod(name string) types.NamespacedName { return types.NamespacedName{Namespace: "ns", Name: name} }

func pvc(name string) types.NamespacedName { return types.NamespacedName{Namespace: "ns", Name: name} }

func newTestPods() (*testPods, *podIndex) {
	pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
	return pods, NewIndex(pods, mountsPVC)
}

// keysOf returns the keys of the entries idx lists under v.
func keysOf[K comparable, O, D, I any, V comparable](idx *Index[K, O, D, I, V], v V) []K {
	var keys []K
	for k := range idx.List(v, client.UnsafeDisableDeepCopy) {
		keys = append(keys, k)
	}
	return keys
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
			if i%7 == 0 {
				// A List flattens a persistent set's keys once per version: the second reads what the first flattened,
				// and the next write's List its own.
				for range 2 {
					listed := sets.New[string]()
					for _, k := range keysOf(byPVC, pod("shared")) {
						listed.Insert(k.Name)
					}
					Expect(listed).To(Equal(want), "List after write %d", i)
				}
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
	ginkgo.It("should list a value's keys beyond a slice's in the order they were added, as a slice holds them", func() {
		pods, byPVC := newTestPods()
		var want []types.NamespacedName
		for i := range 3 * keySetMax {
			pods.Feed(pod(fmt.Sprint("p", i)), testPod{PVCs: []string{"shared"}})
			want = append(want, pod(fmt.Sprint("p", i)))
		}
		Expect(byPVC.lookup(pvc("shared")).many.Len()).To(Equal(len(want)), "held in a persistent Map")
		Expect(keysOf(byPVC, pvc("shared"))).To(Equal(want))
		for i := 0; i < len(want); i += 3 {
			pods.Feed(want[i], testPod{})
		}
		want = slices.DeleteFunc(want, func(k types.NamespacedName) bool { _, ok := pods.Get(k); return !ok })
		pods.Feed(pod("last"), testPod{PVCs: []string{"shared"}})
		want = append(want, pod("last"))
		Expect(keysOf(byPVC, pvc("shared"))).To(Equal(want), "after removals and an add")
		for _, k := range want[keySetMin:] {
			pods.Feed(k, testPod{})
		}
		Expect(byPVC.lookup(pvc("shared")).many.Len()).To(BeZero(), "back in a slice")
		Expect(keysOf(byPVC, pvc("shared"))).To(Equal(want[:keySetMin]), "back in a slice")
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
	ginkgo.It("should map an index of a Tile's values only when the tile changes, and follow it as NewIndex does", func() {
		nodeClaims, pools, _ := newStores()
		var mapped atomic.Int64
		big := NewIndexFrom(pools, TileOf(pools.Reader, func(_ string, e Entry[string, poolFields, struct{}]) bigTile {
			return bigTile{big: e.Derived.CPU >= 3}
		}), func(_ string, t bigTile) []bool {
			mapped.Add(1)
			return []bool{t.big}
		})
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		Expect(keysOf(big, false)).To(ConsistOf("x"))
		Expect(mapped.Load()).To(BeEquivalentTo(1))
		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		Expect(keysOf(big, false)).To(ConsistOf("x"))
		Expect(mapped.Load()).To(BeEquivalentTo(1), "a Derived change that leaves the tile, want nothing mapped")
		put(nodeClaims, nodeClaim("a", "x", 3, "3"))
		Expect(keysOf(big, false)).To(BeEmpty(), "false once x's tile changed")
		Expect(keysOf(big, true)).To(ConsistOf("x"))
		Expect(mapped.Load()).To(BeEquivalentTo(2))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(keysOf(big, true)).To(BeEmpty(), "an entry that stopped existing, want it in no value")
		put(nodeClaims, nodeClaim("a", "x", 4, "4"))
		Expect(keysOf(big, true)).To(ConsistOf("x"), "an entry back with the tile it left with, want it mapped again")
		Expect(mapped.Load()).To(BeEquivalentTo(3))
		ofPools := TileOf(pools.Reader, func(string, Entry[string, poolFields, struct{}]) bigTile { return bigTile{} })
		Expect(func() { NewIndexFrom(newPools(), ofPools, func(string, bigTile) []bool { return nil }) }).
			To(PanicWith(ContainSubstring("another store")))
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

var _ = ginkgo.Describe("Derive FromObject", func() {
	ginkgo.It("should recompute a source only on a change of its object, and a plain Derive on every change of its entry", func() {
		nodeClaims := newNodeClaims()
		var fromObject, plain atomic.Int64
		Derive(nodeClaims.Reader, newPools(), poolOf, func(k types.NamespacedName, e nodeClaimEntry) usage {
			fromObject.Add(1)
			return usageOf(k, e)
		}, usageField, FromObject())
		Derive(nodeClaims.Reader, newPools(), poolOf, func(k types.NamespacedName, e nodeClaimEntry) usage {
			plain.Add(1)
			return usageOf(k, e)
		}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect([]int64{fromObject.Load(), plain.Load()}).To(Equal([]int64{1, 1}))
		// A new slot of the same object, as a sweep stores.
		nodeClaims.s.touch(types.NamespacedName{Name: "a"})
		Expect([]int64{fromObject.Load(), plain.Load()}).To(Equal([]int64{1, 2}), "want only the plain Derive recomputed on the same object")
		put(nodeClaims, nodeClaim("a", "x", 2, "4"))
		Expect([]int64{fromObject.Load(), plain.Load()}).To(Equal([]int64{2, 3}))
	})
	ginkgo.It("should panic on a FromObject of an object that isn't comparable", func() {
		pods, nodes := NewStore[types.NamespacedName, testPod, struct{}, struct{}](), newPools()
		key := func(_ types.NamespacedName, e testPodEntry) string { return e.Object.Node }
		value := func(types.NamespacedName, testPodEntry) usage { return usage{} }
		Expect(func() { Derive(pods.Reader, nodes, key, value, usageField, FromObject()) }).To(PanicWith(ContainSubstring("isn't comparable")))
	})
})
