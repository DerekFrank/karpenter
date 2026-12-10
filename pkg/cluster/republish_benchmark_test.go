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

package cluster_test

import (
	"fmt"
	"runtime"
	"slices"
	"testing"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// BenchmarkInstanceTypeRepublishNodeClaims measures a republish of a NodeClass's 600 instance types, of 12 offerings
// each, with every price changed, over 500 NodeClaims: in flight, each naming every instance type, which read none of
// them; or launched, each labeled with one of them, whose cost reads its offering's price.
func BenchmarkInstanceTypeRepublishNodeClaims(b *testing.B) {
	const instanceTypes, nodeClaims = 600, 500
	names := make([]string, instanceTypes)
	for i := range names {
		names[i] = fmt.Sprintf("instance-type-%d", i)
	}
	for _, launched := range []bool{false, true} {
		b.Run(fmt.Sprintf("launched=%t", launched), func(b *testing.B) {
			f := newStoreFixture(0, 0)
			ref := *test.NodeClaim().Spec.NodeClassRef
			f.srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
			for i := range 10 {
				np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%d", i)}})
				f.version(np)
				f.srcs.Put(np)
			}
			sets := [2]cloudprovider.InstanceTypes{instanceTypeSet(instanceTypes, 12, 1), instanceTypeSet(instanceTypes, 12, 2)}
			publish := func(its cloudprovider.InstanceTypes) {
				e, _ := nodeclass.Get(f.cs.NodeClasses, ref)
				if err := karpentercluster.Publisher(f.cs).Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: its, ObservedGeneration: 1}); err != nil {
					b.Fatal(err)
				}
			}
			publish(sets[0])
			for i := range nodeClaims {
				nc := &v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nc-%d", i), UID: types.UID(fmt.Sprintf("nc-uid-%d", i)),
						Labels: map[string]string{v1.NodePoolLabelKey: fmt.Sprintf("pool-%d", i%10)}},
					Spec: v1.NodeClaimSpec{NodeClassRef: &ref},
				}
				if launched {
					nc.Labels[corev1.LabelInstanceTypeStable] = names[i%instanceTypes]
					nc.Labels[corev1.LabelTopologyZone] = "zone-0"
					nc.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
					nc.Status.ProviderID = fmt.Sprintf("fake://%d", i)
					nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
				} else {
					nc.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{
						{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(names)},
					}
				}
				f.version(nc)
				f.srcs.Put(nc)
			}
			b.ReportAllocs()
			i := 1
			for b.Loop() {
				publish(sets[i%2])
				i++
			}
		})
	}
}

// BenchmarkClusterNodeClaimStatusPatch measures a status patch, a condition's heartbeat, of one of 450 NodeClaims in
// flight, each naming every one of a NodeClass's 600 published instance types: a patch that moves nothing a
// NodeClaim's limits read.
func BenchmarkClusterNodeClaimStatusPatch(b *testing.B) {
	const instanceTypes, nodeClaims = 600, 450
	names := make([]string, instanceTypes)
	for i := range names {
		names[i] = fmt.Sprintf("instance-type-%d", i)
	}
	f := newStoreFixture(0, 0)
	ref := *test.NodeClaim().Spec.NodeClassRef
	f.srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	for i := range 10 {
		np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%d", i)}})
		f.version(np)
		f.srcs.Put(np)
	}
	e, _ := nodeclass.Get(f.cs.NodeClasses, ref)
	if err := karpentercluster.Publisher(f.cs).Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: instanceTypeSet(instanceTypes, 12, 1), ObservedGeneration: 1}); err != nil {
		b.Fatal(err)
	}
	inFlight := make([]*v1.NodeClaim, nodeClaims)
	for i := range inFlight {
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("in-flight-%d", i), UID: types.UID(fmt.Sprintf("in-flight-uid-%d", i)),
				Labels: map[string]string{v1.NodePoolLabelKey: fmt.Sprintf("pool-%d", i%10)}},
			Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(names)},
			}},
		}
		f.version(nc)
		f.srcs.Put(nc)
		inFlight[i] = nc
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		nc := inFlight[i%nodeClaims].DeepCopy()
		nc.StatusConditions().SetTrueWithReason(v1.ConditionTypeLaunched, fmt.Sprint("Heartbeat", i%2), "")
		f.version(nc)
		f.srcs.Put(nc)
		inFlight[i%nodeClaims] = nc
		i++
	}
}

// inFlightCases are the in-flight NodeClaim benchmarks' cases: the instance types a NodeClass publishes, each of which
// every in-flight NodeClaim names, and the in-flight NodeClaims.
var inFlightCases = []struct{ instanceTypes, inFlight int }{{100, 50}, {600, 50}, {600, 450}, {600, 2000}}

// inFlightFixture returns a fixture of 10 NodePools and a NodeClass that publishes instanceTypes instance types, and
// newInFlight, which builds the i'th in-flight NodeClaim, of NodePool i%10, whose requirements name every one of them.
func inFlightFixture(b *testing.B, instanceTypes int) (*storeFixture, func(i int) *v1.NodeClaim) {
	names := make([]string, instanceTypes)
	for i := range names {
		names[i] = fmt.Sprintf("instance-type-%d", i)
	}
	f := newStoreFixture(0, 0)
	ref := *test.NodeClaim().Spec.NodeClassRef
	f.srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	for i := range 10 {
		np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%d", i)}})
		f.version(np)
		f.srcs.Put(np)
	}
	e, _ := nodeclass.Get(f.cs.NodeClasses, ref)
	if err := karpentercluster.Publisher(f.cs).Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: instanceTypeSet(instanceTypes, 12, 1), ObservedGeneration: 1}); err != nil {
		b.Fatal(err)
	}
	return f, func(i int) *v1.NodeClaim {
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("in-flight-%d", i), UID: types.UID(fmt.Sprintf("in-flight-uid-%d", i)),
				Labels: map[string]string{v1.NodePoolLabelKey: fmt.Sprintf("pool-%d", i%10)}},
			Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(names)},
			}},
		}
		f.version(nc)
		return nc
	}
}

// BenchmarkClusterNodeClaimInFlightCreate creates an in-flight NodeClaim naming every instance type of its NodeClass,
// among inFlight others that do too, as a scale-out's parallel creates do, and removes it.
func BenchmarkClusterNodeClaimInFlightCreate(b *testing.B) {
	for _, c := range inFlightCases {
		b.Run(fmt.Sprintf("instancetypes=%d/inflight=%d", c.instanceTypes, c.inFlight), func(b *testing.B) {
			f, newInFlight := inFlightFixture(b, c.instanceTypes)
			defer f.cs.Close()
			for i := range c.inFlight {
				f.srcs.Put(newInFlight(i))
			}
			runtime.GC()
			b.ReportAllocs()
			i := c.inFlight
			for b.Loop() {
				nc := newInFlight(i)
				f.srcs.Put(nc)
				f.srcs.Remove(nc)
				i++
			}
		})
	}
}

// BenchmarkClusterNodeClaimIngest feeds 2000 NodeClaims to cluster state: launched, each with its Node, or in flight,
// each naming every one of its NodeClass's 600 published instance types, as a scale-out creates them.
func BenchmarkClusterNodeClaimIngest(b *testing.B) {
	const nodeClaims, instanceTypes = 2000, 600
	b.Run("launched", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			f := newStoreFixture(nodeClaims, 0)
			runtime.GC()
			b.StartTimer()
			f.ingest()
			b.StopTimer()
			f.cs.Close()
			b.StartTimer()
		}
	})
	b.Run("inflight", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			f, newInFlight := inFlightFixture(b, instanceTypes)
			inFlight := make([]*v1.NodeClaim, nodeClaims)
			for i := range inFlight {
				inFlight[i] = newInFlight(i)
			}
			runtime.GC()
			b.StartTimer()
			for _, nc := range inFlight {
				f.srcs.Put(nc)
			}
			b.StopTimer()
			f.cs.Close()
			b.StartTimer()
		}
	})
}

// BenchmarkInFlightNodeClaimsRetained reports the heap cluster state keeps for 450 in-flight NodeClaims, each naming
// every one of a NodeClass's 600 published instance types, as a scale-out holds them: HeapInuse after a GC, with the
// NodeClaims put, less HeapInuse before, with the NodeClaims built but not yet put.
func BenchmarkInFlightNodeClaimsRetained(b *testing.B) {
	const instanceTypes, nodeClaims = 600, 450
	heapInUse := func() float64 {
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return float64(stats.HeapInuse)
	}
	var retained float64
	for b.Loop() {
		f, newInFlight := inFlightFixture(b, instanceTypes)
		inFlight := make([]*v1.NodeClaim, nodeClaims)
		for i := range inFlight {
			inFlight[i] = newInFlight(i)
		}
		before := heapInUse()
		for _, nc := range inFlight {
			f.srcs.Put(nc)
		}
		retained += heapInUse() - before
		if _, ok := f.cs.NodeClaims.Get(inFlight[0].Name, client.UnsafeDisableDeepCopy); !ok {
			b.Fatalf("NodeClaim %s not in the store", inFlight[0].Name)
		}
		runtime.KeepAlive(f)
		f.cs.Close()
	}
	b.ReportMetric(retained/float64(b.N)/(1<<20), "retained-MiB/op")
}
