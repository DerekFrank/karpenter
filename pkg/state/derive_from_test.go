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
	"sync"
	"sync/atomic"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

// testVolume is a PVC's size, which a pod's projection reads, and how often it was seen, which it leaves out.
type testVolume struct {
	Size int64
	Seen int64
}

type testVolumes = Store[types.NamespacedName, testVolume, struct{}, struct{}]

// podVolumes is a pod's projection: its node and the size of the PVCs it mounts, and nothing else of the pod or its
// PVCs.
type podVolumes struct {
	Node string
	Size int64
}

func (p podVolumes) Equal(o podVolumes) bool { return p == o }

func podVolumesNode(_ types.NamespacedName, p podVolumes) string { return p.Node }

// projectedVolumes is pods onto nodes, each contributing the size of its PVCs through a projection of the pod and the
// PVCs it Reads, counting each pod's projections and contributions.
type projectedVolumes struct {
	pods     *testPods
	volumes  *testVolumes
	nodes    *pools
	d        *Derivation[types.NamespacedName, string, string, poolFields, struct{}, usage]
	projects sync.Map // types.NamespacedName -> *atomic.Int64
	computes sync.Map // types.NamespacedName -> *atomic.Int64
}

func newProjectedVolumes() *projectedVolumes {
	v := &projectedVolumes{pods: NewStore[types.NamespacedName, testPod, struct{}, struct{}](), volumes: NewStore[types.NamespacedName, testVolume, struct{}, struct{}](),
		nodes: newPools()}
	v.d = DeriveFrom(v.pods.Reader, v.nodes, podVolumesNode,
		func(k types.NamespacedName, e testPodEntry, deps Deps[types.NamespacedName, testPod, struct{}, struct{}]) podVolumes {
			tally(&v.projects, k)
			p := podVolumes{Node: e.Object.Node}
			for _, name := range e.Object.PVCs {
				pvc, _ := Dep(deps, v.volumes.Reader, types.NamespacedName{Namespace: k.Namespace, Name: name})
				p.Size += pvc.Object.Size
			}
			return p
		},
		func(k types.NamespacedName, p podVolumes) usage {
			tally(&v.computes, k)
			return usage{CPU: p.Size, Count: 1}
		}, usageField, Reads(v.volumes.Reader, mountsPVC))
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
	ginkgo.It("should keep the contribution laws for the benchmark's requests", func() {
		statetest.ExpectContribution(ginkgo.GinkgoT(), benchUsage{Requests: map[string]int64{"cpu": 3}, Pods: 1}, benchRequestsOf(1, 2), benchRequestsOf(4, 0))
	})
	ginkgo.It("should neither recompute nor notify on a change that leaves the projection equal", func() {
		v := newProjectedVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("y"), testVolume{Size: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x", "y"}})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 5, Count: 1}}}))
		changes := changesOf(v.nodes)
		projects, computes := tallied(&v.projects, pod("a")), tallied(&v.computes, pod("a"))

		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"y", "x"}})
		Expect(tallied(&v.projects, pod("a"))).To(Equal(projects+1), "want the changed pod projected")
		Expect(tallied(&v.computes, pod("a"))).To(Equal(computes), "recomputed a pod whose projection is equal")
		Expect(changes()).To(BeEmpty(), "notified a change that leaves the projection equal")
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 5, Count: 1}}}))
	})
	ginkgo.It("should recompute, commit and notify on a change of the projection", func() {
		v := newProjectedVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		changes := changesOf(v.nodes)
		computes := tallied(&v.computes, pod("a"))

		v.pods.Feed(pod("a"), testPod{Node: "m", PVCs: []string{"x"}})
		Expect(tallied(&v.computes, pod("a"))).To(Equal(computes + 1))
		Expect(changes()).To(ConsistOf("n", "m"))
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"m": {poolUsage: poolUsage{CPU: 2, Count: 1}}}))

		v.pods.Feed(pod("a"), testPod{})
		Expect(changes()).To(ConsistOf("m"))
		Expect(pooled(v.nodes)).To(BeEmpty(), "once the pod went")
	})
	ginkgo.It("should commit nothing on a dep's change that leaves the projection equal", func() {
		v := newProjectedVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		changes := changesOf(v.nodes)
		projects, computes := tallied(&v.projects, pod("a")), tallied(&v.computes, pod("a"))

		for seen := range int64(5) {
			v.volumes.Feed(pvc("x"), testVolume{Size: 2, Seen: seen + 1})
		}
		Expect(tallied(&v.projects, pod("a"))).To(Equal(projects+5), "want the pod reprojected on each of its dep's changes")
		Expect(tallied(&v.computes, pod("a"))).To(Equal(computes), "recomputed a pod whose projection is equal")
		Expect(changes()).To(BeEmpty())
	})
	ginkgo.It("should recompute only the sources that read a dep whose change changes their projection", func() {
		v := newProjectedVolumes()
		v.volumes.Feed(pvc("x"), testVolume{Size: 2})
		v.volumes.Feed(pvc("y"), testVolume{Size: 3})
		v.pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		v.pods.Feed(pod("b"), testPod{Node: "n", PVCs: []string{"y"}})
		v.pods.Feed(pod("c"), testPod{Node: "m", PVCs: []string{"x", "y"}})
		before := map[string]int64{}
		for _, name := range []string{"a", "b", "c"} {
			before["projects/"+name], before["computes/"+name] = tallied(&v.projects, pod(name)), tallied(&v.computes, pod(name))
		}

		v.volumes.Feed(pvc("x"), testVolume{Size: 7})
		Expect(pooled(v.nodes)).To(Equal(map[string]poolFields{"n": {poolUsage: poolUsage{CPU: 10, Count: 2}}, "m": {poolUsage: poolUsage{CPU: 10, Count: 1}}}))
		for _, name := range []string{"a", "c"} {
			Expect(tallied(&v.projects, pod(name))).To(Equal(before["projects/"+name]+1), "%s reads x", name)
			Expect(tallied(&v.computes, pod(name))).To(Equal(before["computes/"+name]+1), "%s reads x", name)
		}
		Expect(tallied(&v.projects, pod("b"))).To(Equal(before["projects/b"]), "projected b, which doesn't read x")
		Expect(tallied(&v.computes, pod("b"))).To(Equal(before["computes/b"]), "recomputed b, which doesn't read x")
	})
	ginkgo.It("should panic on a projection that reads a dep it doesn't declare", func() {
		pods, volumes, nodes := NewStore[types.NamespacedName, testPod, struct{}, struct{}](), NewStore[types.NamespacedName, testVolume, struct{}, struct{}](), newPools()
		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		Expect(func() {
			DeriveFrom(pods.Reader, nodes, podVolumesNode,
				func(k types.NamespacedName, e testPodEntry, deps Deps[types.NamespacedName, testPod, struct{}, struct{}]) podVolumes {
					pvc, _ := Dep(deps, volumes.Reader, types.NamespacedName{Namespace: k.Namespace, Name: "y"})
					return podVolumes{Node: e.Object.Node, Size: pvc.Object.Size}
				}, func(_ types.NamespacedName, p podVolumes) usage { return usage{CPU: p.Size, Count: 1} }, usageField, Reads(volumes.Reader, mountsPVC))
		}).To(PanicWith(ContainSubstring("neither a Reads of the store returns for it")))
	})
	ginkgo.It("should project to the object, and take FromObject with Reads", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		// Another Derive from the NodeClaims that Reads scale, whose change touches every NodeClaim.
		Derive(nodeClaims.Reader, newPools(), poolOf, usageOf, usageField, Reads(scale.Reader, func(types.NamespacedName, nodeClaimEntry) []string { return []string{"s"} }))
		var computes atomic.Int64
		DeriveFrom(nodeClaims.Reader, pools, func(k types.NamespacedName, o ObjectOf[*v1.NodeClaim]) string {
			return poolOf(k, nodeClaimEntry{Object: o.Object})
		},
			ProjectObject[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent],
			func(k types.NamespacedName, o ObjectOf[*v1.NodeClaim]) usage {
				computes.Add(1)
				return usageOf(k, nodeClaimEntry{Object: o.Object})
			}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		Expect(computes.Load()).To(Equal(int64(1)))
		scale.Feed("s", 3)
		Expect(computes.Load()).To(Equal(int64(1)), "recomputed a NodeClaim whose object is the same")
		put(nodeClaims, nodeClaim("a", "x", 2, "4"))
		Expect(computes.Load()).To(Equal(int64(2)))
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 4, Count: 1}}}))

		Expect(func() {
			DeriveFrom(nodeClaims.Reader, newPools(), func(k types.NamespacedName, o ObjectOf[*v1.NodeClaim]) string { return "x" },
				ProjectObject[types.NamespacedName, *v1.NodeClaim, struct{}, nodeClaimIntent],
				func(types.NamespacedName, ObjectOf[*v1.NodeClaim]) usage { return usage{} }, usageField,
				FromObject(), Reads(scale.Reader, func(types.NamespacedName, nodeClaimEntry) []string { return []string{"s"} }))
		}).NotTo(Panic())
	})
	ginkgo.It("should hold a Reserve until the projected contribution covers it, through changes that leave the projection equal", func() {
		pods, volumes, nodes := NewStore[types.NamespacedName, testPod, struct{}, struct{}](), NewStore[types.NamespacedName, testVolume, struct{}, struct{}](), newPools()
		var computes atomic.Int64
		d := DeriveFrom(pods.Reader, nodes, podVolumesNode,
			func(k types.NamespacedName, e testPodEntry, deps Deps[types.NamespacedName, testPod, struct{}, struct{}]) podVolumes {
				p := podVolumes{Node: e.Object.Node}
				for _, name := range e.Object.PVCs {
					pvc, _ := Dep(deps, volumes.Reader, types.NamespacedName{Namespace: k.Namespace, Name: name})
					p.Size += pvc.Object.Size
				}
				return p
			},
			func(_ types.NamespacedName, p podVolumes) launchUsage {
				computes.Add(1)
				return launchUsage{usage: usage{CPU: p.Size, Count: 1}, launched: p.Size > 0}
			}, usageField, Reads(volumes.Reader, mountsPVC))
		nodes.Feed("n", "node-n")
		hold, _, ok := d.Reserve(pod("a"), []string{"n"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(nodes, "n")).To(cpuAndCount(4, 1), "the hold")

		pods.Feed(pod("a"), testPod{Node: "n", PVCs: []string{"x"}})
		Expect(fields(nodes, "n")).To(cpuAndCount(4, 1), "the hold, over a real contribution that doesn't cover it")
		volumes.Feed(pvc("x"), testVolume{Seen: 1})
		Expect(fields(nodes, "n")).To(cpuAndCount(4, 1), "the hold, over a dep change that leaves the projection equal")
		volumes.Feed(pvc("x"), testVolume{Size: 3})
		Expect(fields(nodes, "n")).To(cpuAndCount(3, 1), "the real contribution that covers the hold, in its place")
		hold.Release()
		Expect(fields(nodes, "n")).To(cpuAndCount(3, 1), "after a Release of a hold that ended")

		hold, _, ok = d.Reserve(pod("b"), []string{"n"}, cpu(5), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(nodes, "n")).To(cpuAndCount(8, 2))
		hold.Release()
		Expect(fields(nodes, "n")).To(cpuAndCount(3, 1), "after a Release")

		_, _, ok = d.Reserve(pod("a"), []string{"n"}, cpu(3), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(nodes, "n")).To(cpuAndCount(3, 1), "a hold the real contribution covers already, held as nothing")
		computes.Store(0)
		volumes.Feed(pvc("x"), testVolume{Size: 3, Seen: 2})
		Expect(computes.Load()).To(BeZero(), "recomputed a source without a hold whose projection is equal")
	})
	ginkgo.It("should converge under concurrent changes of the sources and their deps", func() {
		v := newProjectedVolumes()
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
			for _, name := range e.Object.PVCs {
				pvc, _ := v.volumes.Get(types.NamespacedName{Namespace: k.Namespace, Name: name})
				f.CPU += pvc.Object.Size
			}
			want[e.Object.Node] = f
		}
		Expect(pooled(v.nodes)).To(Equal(want), "the nodes, against a recount of the pods and their volumes")
	})
})
