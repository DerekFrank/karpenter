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

package cluster

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

type costBenchmark struct {
	nodePools  []*v1.NodePool
	nodeClaims []*v1.NodeClaim
	// store holds every NodeClaim, as cluster state's does in production, so that a cost tracker derived from it
	// counts them all as it's constructed, without the objects counting toward the heap it retains.
	store *NodeClaims
	// instanceTypes hold the NodePools' NodeClass's instance types, published as the feed publishes them.
	instanceTypes *InstanceTypes
}

// newCostBenchmark creates wide-open NodePools with nodeClaimsPerNodePool NodeClaims each, spread over
// instanceTypesPerNodePool instance types.
func newCostBenchmark(nodePools, nodeClaimsPerNodePool, instanceTypesPerNodePool int) *costBenchmark {
	instanceTypes := fake.InstanceTypesAssorted()
	bm := &costBenchmark{}
	for i := range nodePools {
		np := &v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nodepool-%d", i)}}
		np.Spec.Template.Spec.NodeClassRef = test.NodePool().Spec.Template.Spec.NodeClassRef
		bm.nodePools = append(bm.nodePools, np)
		for j := range nodeClaimsPerNodePool {
			it := instanceTypes[(i*instanceTypesPerNodePool+j%instanceTypesPerNodePool)%len(instanceTypes)]
			bm.nodeClaims = append(bm.nodeClaims, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", np.Name, j),
				Labels: map[string]string{
					v1.NodePoolLabelKey:            np.Name,
					corev1.LabelInstanceTypeStable: it.Name,
					v1.CapacityTypeLabelKey:        it.Offerings[0].CapacityType(),
					corev1.LabelTopologyZone:       it.Offerings[0].Zone(),
				},
			}, Spec: v1.NodeClaimSpec{NodeClassRef: test.NodeClaim().Spec.NodeClassRef}})
		}
	}
	srcs := statetest.NewSources()
	provider := fake.NewCloudProvider()
	provider.InstanceTypeList = instanceTypes
	s := New(context.Background(), clock.RealClock{}, nil, provider, WithSources(func(obj client.Object) state.Newest { return srcs.For(obj) }))
	for _, nodeClaim := range bm.nodeClaims {
		srcs.Put(nodeClaim)
	}
	for _, np := range bm.nodePools {
		srcs.Put(np)
	}
	ref := bm.nodePools[0].Spec.Template.Spec.NodeClassRef
	srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	// Publish the NodeClass's instance types, as the feed does.
	nc, _ := s.NodeClasses.Get(*ref)
	lo.Must0(s.InstanceTypePublisher.Publish(*ref, &nc, cloudprovider.InstanceTypeSet{Items: instanceTypes, ObservedGeneration: 1}))
	bm.store = s.NodeClaims
	bm.instanceTypes = s.InstanceTypes
	return bm
}

// newClusterCost returns a cost tracker counting every one of the benchmark's NodeClaims.
func (bm *costBenchmark) newClusterCost(ctx context.Context) *ClusterCost {
	return newClusterCost(ctx, bm.instanceTypes, bm.store)
}

// price reads each NodePool's instance types and prices the offerings it counts with them.
func (bm *costBenchmark) price(ctx context.Context, b *testing.B, clusterCost *ClusterCost) {
	for _, np := range bm.nodePools {
		if err := clusterCost.RefreshPrices(ctx, np); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClusterCostRetained reports the heap the cost tracker keeps after tracking every NodeClaim and one pricing
// refresh per NodePool.
func BenchmarkClusterCostRetained(b *testing.B) {
	for _, tc := range []struct{ nodeClaims, instanceTypes int }{{1, 1}, {40, 4}, {40, 40}} {
		b.Run(fmt.Sprintf("nodepools=25/nodeclaims=%d/instancetypes=%d", tc.nodeClaims, tc.instanceTypes), func(b *testing.B) {
			ctx := context.Background()
			bm := newCostBenchmark(25, tc.nodeClaims, tc.instanceTypes)
			var retained float64
			b.ReportAllocs()
			for b.Loop() {
				before := heapInUse()
				clusterCost := bm.newClusterCost(ctx)
				bm.price(ctx, b, clusterCost)
				retained += heapInUse() - before
				runtime.KeepAlive(clusterCost)
			}
			b.ReportMetric(retained/float64(b.N), "retained-B/op")
		})
	}
}

// BenchmarkClusterCostUpdateOfferings measures a pricing refresh of every NodePool.
func BenchmarkClusterCostUpdateOfferings(b *testing.B) {
	ctx := context.Background()
	bm := newCostBenchmark(25, 40, 40)
	clusterCost := bm.newClusterCost(ctx)
	instanceTypes := fake.InstanceTypesAssorted()
	b.ReportAllocs()
	for b.Loop() {
		for _, np := range bm.nodePools {
			clusterCost.UpdateOfferings(ctx, np, instanceTypes)
		}
	}
}
