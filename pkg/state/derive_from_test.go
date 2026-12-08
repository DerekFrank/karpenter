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
	"sync"
	"sync/atomic"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// testVolume is a PVC's size, which a pod's contribution reads, and how often it was seen, which it leaves out.
type testVolume struct {
	Size int64
	Seen int64
}

type testVolumes = Store[types.NamespacedName, testVolume, struct{}, struct{}]

// podVolumes is what a pod's entry carries of the PVCs it mounts: the size of each, by its key, which a Derive from the
// PVCs contributes through a selector of the pods that mount it.
type podVolumes struct {
	Sizes Map[types.NamespacedName, volumeSize] // bounded: the PVCs a pod mounts
}

type volumeSize int64

func (v volumeSize) Equal(o volumeSize) bool { return v == o }

type (
	mountingPods     = Store[types.NamespacedName, testPod, podVolumes, struct{}]
	mountingPodEntry = Entry[testPod, podVolumes, struct{}]
)

// podTile is a pod's tile: its node, the PVCs it mounts, as a set, and their sizes its entry carries, and nothing else
// of the pod.
type podTile struct {
	Node  string
	PVCs  []string // sorted, each once
	Sizes Map[types.NamespacedName, volumeSize]
}

func (p podTile) Equal(o podTile) bool {
	return p.Node == o.Node && slices.Equal(p.PVCs, o.PVCs) && p.Sizes.Equal(o.Sizes, volumeSize.Equal)
}

func podTileNode(_ types.NamespacedName, p podTile) string { return p.Node }

func mountsOf(k types.NamespacedName, pvcs []string) []types.NamespacedName {
	keys := make([]types.NamespacedName, 0, len(pvcs))
	for _, name := range pvcs {
		keys = append(keys, types.NamespacedName{Namespace: k.Namespace, Name: name})
	}
	return keys
}

// tiledVolumes is pods onto nodes, each contributing the size of its PVCs through the pod's tile, which holds the sizes
// a Derive from the PVCs carries onto the pod's entry, counting each tile run, each PVC's contribution and each pod's.
type tiledVolumes struct {
	pods     *mountingPods
	volumes  *testVolumes
	nodes    *pools
	podTiles *Tile[types.NamespacedName, testPod, podVolumes, struct{}, podTile]
	d        *Derivation[types.NamespacedName, string, string, poolFields, struct{}, launchUsage]
	tiles    sync.Map // types.NamespacedName -> *atomic.Int64: source tile runs, by pod
	volRuns  sync.Map // types.NamespacedName -> *atomic.Int64: PVC contribution runs, by PVC
	keys     sync.Map // types.NamespacedName -> *atomic.Int64
	computes sync.Map // types.NamespacedName -> *atomic.Int64
}

func newTiledVolumes() *tiledVolumes {
	v := &tiledVolumes{pods: NewStore[types.NamespacedName, testPod, podVolumes, struct{}](), volumes: NewStore[types.NamespacedName, testVolume, struct{}, struct{}](),
		nodes: newPools()}
	byMount := NewIndex(v.pods, func(k types.NamespacedName, e mountingPodEntry) []types.NamespacedName {
		return mountsOf(k, e.Object.PVCs)
	})
	Derive(v.volumes.Reader, v.pods,
		func(k types.NamespacedName, _ Entry[testVolume, struct{}, struct{}]) GenericSelector[types.NamespacedName] {
			return Containing(byMount, k)
		},
		func(k types.NamespacedName, e Entry[testVolume, struct{}, struct{}]) Keyed[types.NamespacedName, volumeSize] {
			tally(&v.volRuns, k)
			return Keyed[types.NamespacedName, volumeSize]{Key: k, Value: volumeSize(e.Object.Size), Set: true}
		},
		func(d *podVolumes) *Map[types.NamespacedName, volumeSize] { return &d.Sizes })
	v.podTiles = TileOf(v.pods.Reader, func(k types.NamespacedName, e mountingPodEntry) podTile {
		tally(&v.tiles, k)
		pvcs := slices.Clone(e.Object.PVCs)
		slices.Sort(pvcs)
		return podTile{Node: e.Object.Node, PVCs: slices.Compact(pvcs), Sizes: e.Derived.Sizes}
	})
	v.d = DeriveFrom(v.podTiles, v.nodes,
		func(k types.NamespacedName, p podTile) string {
			tally(&v.keys, k)
			return p.Node
		},
		func(k types.NamespacedName, p podTile) launchUsage {
			tally(&v.computes, k)
			u := launchUsage{usage: usage{Count: 1}}
			for _, size := range p.Sizes.All() {
				u.CPU += int64(size)
			}
			u.launched = u.CPU > 0
			return u
		}, usageField)
	return v
}

func tally(counts *sync.Map, k types.NamespacedName) {
	n, _ := counts.LoadOrStore(k, new(atomic.Int64))
	n.(*atomic.Int64).Add(1)
}

func tallied(counts *sync.Map, k types.NamespacedName) int64 {
	n, ok := counts.Load(k)
	if !ok {
		return 0
	}
	return n.(*atomic.Int64).Load()
}

// work is how often a source's key and contribution ran.
func (v *tiledVolumes) work(k types.NamespacedName) [2]int64 {
	return [2]int64{tallied(&v.keys, k), tallied(&v.computes, k)}
}

// changesOf records the keys of every change of s's entries.
func changesOf(s *pools) func() []string {
	var mu sync.Mutex
	var keys []string
	s.Subscribe(func(c Change[string, string, poolFields, struct{}]) {
		mu.Lock()
		defer mu.Unlock()
		keys = append(keys, c.Key)
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		defer func() { keys = nil }()
		return keys
	}
}

var _ = ginkgo.Describe("DeriveFrom", func() {
	ginkgo.It("should run neither the key nor the contribution, commit nothing and notify no one on a change that leaves the source tile equal", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("y"), testVolume{Size: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x", "y"}})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 5, Count: 1}}}))
		changes := changesOf(v.nodes)
		tiles, work := tallied(&v.tiles, pod("a")), v.work(pod("a"))

		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"y", "x"}})
		Expect(tallied(&v.tiles, pod("a"))).To(Equal(tiles+2), "want the changed pod's tile run on the change alone, before and after it")
		Expect(v.work(pod("a"))).To(Equal(work), "ran the key or the contribution of a pod whose tile is equal")
		Expect(changes()).To(BeEmpty(), "notified a change that leaves the tile equal")
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 5, Count: 1}}}))
	})
	ginkgo.It("should run neither the key nor the contribution on an apply that finds the tiles the committed record was computed from", func() {
		// An apply that reads a slot whose tiles are those committed: as after a change and its reverse, or a dep's
		// apply, which the change alone can't skip.
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x", "x"}})
		work := v.work(pod("a"))
		v.d.apply(pod("a"))
		Expect(v.work(pod("a"))).To(Equal(work), "recomputed a source whose tiles are those committed")

		// The committed record is the source's slot: another slot, of an equal tile, is unchanged too.
		nodeClaims, pools := newNodeClaims(), newPools()
		var computes atomic.Int64
		d := DeriveFrom(TileOf(nodeClaims.Reader, func(_ types.NamespacedName, e nodeClaimEntry) Object[string] {
			return Object[string]{Object: e.Object.Labels[v1.NodePoolLabelKey]}
		}), pools, func(_ types.NamespacedName, p Object[string]) string { return p.Object },
			func(types.NamespacedName, Object[string]) launchUsage {
				computes.Add(1)
				return launchUsage{usage: usage{Count: 1}}
			}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		put(nodeClaims, nodeClaim("a", "x", 2, "4"))
		Expect(computes.Load()).To(Equal(int64(1)), "recomputed a change that leaves the tile equal")
		d.apply(types.NamespacedName{Name: "a"})
		Expect(computes.Load()).To(Equal(int64(1)), "recomputed a source whose slot isn't the one committed, of an equal tile")
		put(nodeClaims, nodeClaim("a", "y", 3, "4"))
		Expect(computes.Load()).To(Equal(int64(2)))
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{Count: 1}}}))
	})
	ginkgo.It("should recompute on an apply that finds a slot of another tile than the one committed, before its change is applied", func() {
		// An apply that reads a slot the DeriveFrom's own subscription hasn't applied yet, as a retry or a dep's apply
		// may: a subscriber ahead of the DeriveFrom's applies it during the change's notify.
		nodeClaims, pools := newNodeClaims(), newPools()
		var d *Derivation[types.NamespacedName, string, string, poolFields, struct{}, launchUsage]
		var seen []map[string]poolFields
		nodeClaims.Subscribe(func(c Change[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent]) {
			if d != nil {
				d.apply(c.Key)
				seen = append(seen, pooled(pools))
			}
		})
		d = DeriveFrom(TileOf(nodeClaims.Reader, func(_ types.NamespacedName, e nodeClaimEntry) Object[string] {
			return Object[string]{Object: e.Object.Labels[v1.NodePoolLabelKey]}
		}), pools, func(_ types.NamespacedName, p Object[string]) string { return p.Object },
			func(types.NamespacedName, Object[string]) launchUsage {
				return launchUsage{usage: usage{Count: 1}}
			}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		put(nodeClaims, nodeClaim("a", "y", 2, "0"))
		Expect(seen).To(HaveLen(2))
		Expect(seen[1]).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{Count: 1}}}), "kept the committed record of another tile")
	})
	ginkgo.It("should recompute, commit and notify on a change of the source tile", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("y"), testVolume{Size: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		changes := changesOf(v.nodes)
		work := v.work(pod("a"))

		v.pods.Feed(pod("a"), testPod{Node: "m", PVCs: []string{"x"}})
		Expect(v.work(pod("a"))).To(Equal([2]int64{work[0] + 1, work[1] + 1}))
		Expect(changes()).To(ConsistOf("n", "m"))
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"m": {poolUsage: poolUsage{CPU: 2, Count: 1}}}))

		v.pods.Feed(pod("a"), testPod{Node: "m", PVCs: []string{"x", "y"}})
		Expect(changes()).To(ConsistOf("m"))
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"m": {poolUsage: poolUsage{CPU: 5, Count: 1}}}), "once the pod reads y too")
		v.volumes.Feed(pvc("x"), testVolume{Size: 4})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"m": {poolUsage: poolUsage{CPU: 7, Count: 1}}}), "once x, which the pod reads, changed")

		v.pods.Feed(pod("a"), testPod{Node: "m", PVCs: []string{"y"}})
		v.volumes.Feed(pvc("x"), testVolume{Size: 9})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"m": {poolUsage: poolUsage{CPU: 3, Count: 1}}}), "once the pod no longer reads x")

		v.pods.Feed(pod("a"), testPod{})
		Expect(changes()).To(ContainElement("m"))
		Expect(pooled(v.nodes)).To(BeEmpty(), "once the pod went")
	})
	ginkgo.It("should write no pod and recompute no node on a PVC change that leaves its contribution equal", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		v.pods.Feed(pod("b"), testPod{Node: "m", PVCs: []string{"x"}})
		changes := changesOf(v.nodes)
		tiles := map[string]int64{"a": tallied(&v.tiles, pod("a")), "b": tallied(&v.tiles, pod("b"))}
		work := map[string][2]int64{"a": v.work(pod("a")), "b": v.work(pod("b"))}

		for seen := range int64(5) {
			v.volumes.Feed(pvc("x"), testVolume{Size: 2, Seen: seen + 1})
		}
		for _, name := range []string{"a", "b"} {
			Expect(tallied(&v.tiles, pod(name))).To(Equal(tiles[name]), "ran the tile of %s, whose PVC's size is equal", name)
			Expect(v.work(pod(name))).To(Equal(work[name]), "recomputed %s, whose PVC's size is equal", name)
		}
		Expect(changes()).To(BeEmpty())
	})
	ginkgo.It("should recompute only the pods that mount a PVC whose contribution changed", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("y"), testVolume{Size: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		v.pods.Feed(pod("b"), testPod{Node: "n", PVCs: []string{"y"}})
		v.pods.Feed(pod("c"), testPod{Node: "m", PVCs: []string{"x", "y"}})
		before := map[string][2]int64{}
		for _, name := range []string{"a", "b", "c"} {
			before[name] = v.work(pod(name))
		}
		bTiles := tallied(&v.tiles, pod("b"))

		v.volumes.Feed(pvc("x"), testVolume{Size: 7})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 10, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 10, Count: 1}}}))
		for _, name := range []string{"a", "c"} {
			Expect(v.work(pod(name))[1]).To(Equal(before[name][1]+1), "%s reads x", name)
		}
		Expect(v.work(pod("b"))).To(Equal(before["b"]), "recomputed b, which doesn't read x")
		Expect(tallied(&v.tiles, pod("b"))).To(Equal(bTiles), "ran the tile of b, which doesn't read x")
	})
	ginkgo.It("should compute a PVC's contribution once per change of it, however many pods mount it", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("unread"), testVolume{Size: 2})
		for i := range 20 {
			v.pods.Feed(pod(fmt.Sprint("p", i)), testPod{Node: fmt.Sprint("n", i%3), PVCs: []string{"x"}})
		}
		runs, unread := tallied(&v.volRuns, pvc("x")), tallied(&v.volRuns, pvc("unread"))
		Expect(runs).To(Equal(int64(1)), "want x's contribution computed once for the 20 pods that mount it")

		v.volumes.Feed(pvc("x"), testVolume{Size: 2, Seen: 1})
		Expect(tallied(&v.volRuns, pvc("x"))).To(Equal(runs+1), "want the contribution computed once on a change that leaves it equal")
		v.volumes.Feed(pvc("x"), testVolume{Size: 3})
		Expect(tallied(&v.volRuns, pvc("x"))).To(Equal(runs+2), "want the contribution computed once on a change of it")
		Expect(pooled(v.nodes)).To(HaveEach(HaveField("CPU", BeNumerically(">=", 18))))
		v.volumes.Feed(pvc("unread"), testVolume{Size: 4})
		Expect(tallied(&v.volRuns, pvc("unread"))).To(Equal(unread+1), "want a PVC no pod mounts computed once on a change of it")
	})
	ginkgo.It("should converge on a PVC that changes while a pod's recompute reads its size", func() {
		v := newTiledVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		var changed atomic.Bool
		other := newPools()
		DeriveFrom(v.podTiles, other, podTileNode, func(_ types.NamespacedName, p podTile) usage {
			// The PVC changes after this recompute read the pod's tile, and before it commits, which writes the pod's
			// entry: the commit is refused, and the recompute of the pod's new entry holds.
			if changed.CompareAndSwap(false, true) {
				v.volumes.Feed(pvc("x"), testVolume{Size: 5})
			}
			u := usage{Count: 1}
			for _, size := range p.Sizes.All() {
				u.CPU += int64(size)
			}
			return u
		}, usageField)
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		Expect(pooled(other)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 5, Count: 1}}}), "the node, once the PVC the recompute read changed")
	})
	ginkgo.It("should take the object tile, which compares the object by identity", func() {
		nodeClaims, pools := newNodeClaims(), newPools()
		var computes atomic.Int64
		DeriveFrom(ObjectTile(nodeClaims.Reader), pools, func(k types.NamespacedName, o Object[*v1.NodeClaim]) string {
			return poolOf(k, nodeClaimEntry{Object: o.Object})
		},
			func(k types.NamespacedName, o Object[*v1.NodeClaim]) usage {
				computes.Add(1)
				return usageOf(k, nodeClaimEntry{Object: o.Object})
			}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(computes.Load()).To(Equal(int64(1)))
		// A new slot of the same object, as a sweep stores.
		nodeClaims.s.touch(types.NamespacedName{Name: "a"})
		Expect(computes.Load()).To(Equal(int64(1)), "recomputed a NodeClaim whose object is the same")
		put(nodeClaims, nodeClaim("a", "x", 2, "4"))
		Expect(computes.Load()).To(Equal(int64(2)))
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 4, Count: 1}}}))
	})
	ginkgo.It("should hold a Reserve through changes that leave the tiles equal, until the contribution covers it", func() {
		v := newTiledVolumes()
		v.nodes.Feed("n", "node-n")
		v.volumes.Feed(pvc("x"), testVolume{Seen: 1})
		hold, _, ok := v.d.Reserve(pod("a"), []string{"n"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(v.nodes, "n")).To(cpuAndCount(4, 1), "the hold")

		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		Expect(fields(v.nodes, "n")).To(cpuAndCount(4, 1), "the hold, over a real contribution that doesn't cover it")
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x", "x"}})
		v.volumes.Feed(pvc("x"), testVolume{Seen: 2})
		Expect(fields(v.nodes, "n")).To(cpuAndCount(4, 1), "the hold, over changes that leave the tiles equal")
		held := v.work(pod("a"))
		v.d.apply(pod("a"))
		Expect(v.work(pod("a"))).To(Equal([2]int64{held[0] + 1, held[1] + 1}), "skipped the comparison's work for a source that holds")
		v.volumes.Feed(pvc("x"), testVolume{Size: 3})
		Expect(fields(v.nodes, "n")).To(cpuAndCount(3, 1), "the real contribution that covers the hold, in its place")
		hold.Release()
		Expect(fields(v.nodes, "n")).To(cpuAndCount(3, 1), "after a Release of a hold that ended")

		hold, _, ok = v.d.Reserve(pod("b"), []string{"n"}, cpu(5), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(v.nodes, "n")).To(cpuAndCount(8, 2))
		hold.Release()
		Expect(fields(v.nodes, "n")).To(cpuAndCount(3, 1), "after a Release")

		work := v.work(pod("a"))
		v.volumes.Feed(pvc("x"), testVolume{Size: 3, Seen: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x", "x", "x"}})
		Expect(v.work(pod("a"))).To(Equal(work), "recomputed a source whose hold ended, over changes that leave the tiles equal")
	})
	ginkgo.It("should end a hold once its source object goes, over a tile that stays equal", func() {
		nodeClaims, nodes := newNodeClaims(), newPools()
		poolTile := TileOf(nodeClaims.Reader, func(_ types.NamespacedName, e nodeClaimEntry) Object[string] {
			return Object[string]{Object: e.Object.Labels[v1.NodePoolLabelKey]}
		})
		d := DeriveFrom(poolTile, nodes, func(_ types.NamespacedName, p Object[string]) string { return p.Object },
			func(types.NamespacedName, Object[string]) launchUsage {
				return launchUsage{usage: usage{Count: 1}}
			}, usageField)
		nodes.Feed("x", "pool-x")
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		_, _, ok := d.Reserve(types.NamespacedName{Name: "a"}, []string{"x"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(nodes, "x")).To(cpuAndCount(4, 1), "the hold")
		replaced := nodeClaim("a", "x", 2, "0")
		replaced.UID = "other"
		put(nodeClaims, replaced)
		Expect(fields(nodes, "x")).To(cpuAndCount(0, 1), "the real contribution, once another object replaced the one the hold is for")
	})
	ginkgo.It("should converge under concurrent changes of the pods and the PVCs they mount", func() {
		v := newTiledVolumes()
		const writers, writes, nPods, nVolumes = 8, 300, 20, 6
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(uint64(w), 0)) //nolint:gosec // a seeded source makes failures reproducible
				for range writes {
					if r.IntN(2) == 0 {
						volume := testVolume{Size: r.Int64N(4), Seen: r.Int64N(1000)}
						if r.IntN(8) == 0 {
							volume = testVolume{}
						}
						v.volumes.Feed(pvc(fmt.Sprint("v", r.IntN(nVolumes))), volume)
						continue
					}
					p := testPod{Node: fmt.Sprint("n", r.IntN(3))}
					for range r.IntN(3) {
						p.PVCs = append(p.PVCs, fmt.Sprint("v", r.IntN(nVolumes)))
					}
					if r.IntN(8) == 0 {
						p = testPod{}
					}
					v.pods.Feed(pod(fmt.Sprint("p", r.IntN(nPods))), p)
				}
			})
		}
		wg.Wait()
		want := map[string]poolFields{}
		for k, e := range v.pods.List() {
			f := want[e.Object.Node]
			f.Count++
			pvcs := slices.Clone(e.Object.PVCs)
			slices.Sort(pvcs)
			for _, name := range slices.Compact(pvcs) {
				pvc, _ := v.volumes.Get(types.NamespacedName{Namespace: k.Namespace, Name: name})
				f.CPU += pvc.Object.Size
			}
			want[e.Object.Node] = f
		}
		Expect(pooled(v.nodes)).To(Equal(want), "the nodes, against a recount of the pods and their volumes")
	})
})
