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
	"maps"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// BenchmarkDeriveOneKey changes the contribution of one of 1000 sources to one key, Derive's hot path.
func BenchmarkDeriveOneKey(b *testing.B) {
	nodeClaims, s, _ := newStores()
	versions := make([]uint64, 1000)
	for i := range versions {
		versions[i] = 1
		put(nodeClaims, nodeClaim(fmt.Sprintf("nc-%d", i), "x", 1, "1"))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		n := i % len(versions)
		versions[n]++
		put(nodeClaims, nodeClaim(fmt.Sprintf("nc-%d", n), "x", versions[n], fmt.Sprint(1+versions[n]%2)))
	}
	b.StopTimer()
	if got := fields(s, "x").Count; got != len(versions) {
		b.Fatalf("x counts %d, want %d", got, len(versions))
	}
}

// BenchmarkFeedIndexed feeds one of 1000 pods a new object, with and without an index on its PVCs, the cost Index adds
// to a write. With moved, each pod alternates between two PVCs, each mounted by 10 pods; without, it alternates between
// two nodes and keeps its PVC.
func BenchmarkFeedIndexed(b *testing.B) {
	for _, c := range []struct{ indexed, moved bool }{{false, true}, {true, true}, {true, false}} {
		indexed, moved := c.indexed, c.moved
		b.Run(fmt.Sprintf("indexed=%t/moved=%t", indexed, moved), func(b *testing.B) {
			pods := NewStore[types.NamespacedName, testPod, struct{}, struct{}]()
			if indexed {
				NewIndex(pods, mountsPVC)
			}
			names := make([]types.NamespacedName, 1000)
			objects := [2][]testPod{make([]testPod, len(names)), make([]testPod, len(names))}
			for i := range names {
				names[i] = pod(fmt.Sprintf("p-%d", i))
				for v := range objects {
					if moved {
						objects[v][i] = testPod{PVCs: []string{fmt.Sprintf("pvc-%d", (i+v*50)%100)}}
					} else {
						objects[v][i] = testPod{Node: fmt.Sprint(v), PVCs: []string{fmt.Sprintf("pvc-%d", i%100)}}
					}
				}
				pods.Feed(names[i], objects[0][i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				n := i % len(names)
				pods.Feed(names[n], objects[(i/len(names)+1)%2][n])
			}
		})
	}
}

// benchPod is a pod of BenchmarkProjectedReads: the node it's bound to, the PVC it mounts, its CPU request, and a
// generation its contribution doesn't read.
type benchPod struct {
	Node       string
	PVC        string
	CPU        int64
	Generation int64
}

// benchUsage is the usage of the pods bound to a node, the field a benchRequests contributes to.
type benchUsage struct {
	Requests map[string]int64 // bounded: the resources a pod requests
	Pods     int
}

type benchNodeFields struct{ Usage benchUsage }

func benchUsageField(f *benchNodeFields) *benchUsage { return &f.Usage }

// benchRequests is a pod's contribution to its node's usage: its requests, built afresh on each recompute as a pod's
// are, and one pod.
type benchRequests struct {
	requests map[string]int64 // bounded: the resources a pod requests
	pods     int
}

func (r benchRequests) Update(f benchUsage, prev benchRequests) benchUsage {
	requests := make(map[string]int64, len(f.Requests)+len(r.requests))
	maps.Copy(requests, f.Requests)
	for name, n := range prev.requests {
		requests[name] -= n
	}
	for name, n := range r.requests {
		requests[name] += n
	}
	maps.DeleteFunc(requests, func(_ string, n int64) bool { return n == 0 })
	if len(requests) == 0 {
		requests = nil
	}
	return benchUsage{Requests: requests, Pods: f.Pods + r.pods - prev.pods}
}

func (r benchRequests) Equal(o benchRequests) bool {
	return r.pods == o.pods && maps.Equal(r.requests, o.requests)
}

func (benchRequests) Covers(benchRequests) bool { return false }

// benchProjection is what a benchPod's contribution reads: its node, its CPU and its PVC's size, and not its
// generation or how often its PVC was seen.
type benchProjection struct {
	Node string
	CPU  int64
	Size int64
}

func (p benchProjection) Equal(o benchProjection) bool { return p == o }

func benchRequestsOf(cpu, size int64) benchRequests {
	return benchRequests{requests: map[string]int64{"cpu": cpu, "storage": size}, pods: 1}
}

type benchPodEntry = Entry[benchPod, struct{}, struct{}]

func benchMounts(k types.NamespacedName, e benchPodEntry) []types.NamespacedName {
	return []types.NamespacedName{{Namespace: k.Namespace, Name: e.Object.PVC}}
}

// BenchmarkProjectedReads changes one of 1000 pods on 100 nodes in a way its contribution doesn't read, and the PVC it
// mounts, which 10 pods mount, in a way none of theirs does: pods onto nodes with Reads of the PVCs, as a Derive whose
// value reads the PVC, and as a DeriveFrom whose projection does and leaves out what changed. Each event recomputes 11
// contributions with Derive, all equal, and projects 11 pods with DeriveFrom, and recomputes none.
func BenchmarkProjectedReads(b *testing.B) {
	for _, projected := range []bool{false, true} {
		b.Run(fmt.Sprintf("projected=%t", projected), func(b *testing.B) {
			pods := NewStore[types.NamespacedName, benchPod, struct{}, struct{}]()
			volumes := NewStore[types.NamespacedName, testVolume, struct{}, struct{}]()
			nodes := NewStore[string, struct{}, benchNodeFields, struct{}]()
			nodeOf := func(_ types.NamespacedName, e benchPodEntry) string { return e.Object.Node }
			if projected {
				DeriveFrom(pods.Reader, nodes, func(_ types.NamespacedName, p benchProjection) string { return p.Node },
					func(k types.NamespacedName, e benchPodEntry, deps Deps[types.NamespacedName, benchPod, struct{}, struct{}]) benchProjection {
						v, _ := Dep(deps, volumes.Reader, types.NamespacedName{Namespace: k.Namespace, Name: e.Object.PVC})
						return benchProjection{Node: e.Object.Node, CPU: e.Object.CPU, Size: v.Object.Size}
					},
					func(_ types.NamespacedName, p benchProjection) benchRequests { return benchRequestsOf(p.CPU, p.Size) },
					benchUsageField, Reads(volumes.Reader, benchMounts))
			} else {
				Derive(pods.Reader, nodes, nodeOf, func(k types.NamespacedName, e benchPodEntry) benchRequests {
					v, _ := volumes.Get(types.NamespacedName{Namespace: k.Namespace, Name: e.Object.PVC}, client.UnsafeDisableDeepCopy)
					return benchRequestsOf(e.Object.CPU, v.Object.Size)
				}, benchUsageField, Reads(volumes.Reader, benchMounts))
			}
			names := make([]types.NamespacedName, 1000)
			objects := make([]benchPod, len(names))
			seen := make([]testVolume, 100)
			for i := range seen {
				seen[i] = testVolume{Size: int64(i + 1)}
				volumes.Feed(pvc(fmt.Sprint("pvc-", i)), seen[i])
			}
			for i := range names {
				names[i] = pod(fmt.Sprint("p-", i))
				objects[i] = benchPod{Node: fmt.Sprint("n-", i%100), PVC: fmt.Sprint("pvc-", i/10), CPU: 1}
				pods.Feed(names[i], objects[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				n := i % len(names)
				objects[n].Generation++
				pods.Feed(names[n], objects[n])
				seen[n/10].Seen++
				volumes.Feed(pvc(objects[n].PVC), seen[n/10])
			}
			b.StopTimer()
			total := 0
			for _, e := range nodes.List() {
				total += e.Derived.Usage.Pods
			}
			if total != len(names) {
				b.Fatalf("the nodes count %d pods, want %d", total, len(names))
			}
		})
	}
}
