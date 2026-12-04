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
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	fakecp "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclass/instancetypes"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// instanceTypeFixture is cluster state over sources with one NodePool and its NodeClass, whose instance types the
// provider reports.
type instanceTypeFixture struct {
	cs       karpentercluster.State
	provider *fakecp.CloudProvider
	nodePool *v1.NodePool
	request  reconcile.Request
}

func newInstanceTypeFixture(b *testing.B) *instanceTypeFixture {
	srcs := statetest.NewSources()
	provider := fakecp.NewCloudProvider()
	state := karpentercluster.New(options.ToContext(context.Background(), test.Options()), clock.NewFakeClock(time.Now()), nil, provider,
		karpentercluster.WithSources(func(obj client.Object) karpenterstate.Newest { return srcs.For(obj) }))
	b.Cleanup(state.Close)
	np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "default"}})
	ref := np.Spec.Template.Spec.NodeClassRef
	srcs.Put(np, &testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	return &instanceTypeFixture{cs: state, provider: provider, nodePool: np, request: reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}}
}

func (f *instanceTypeFixture) publish(b *testing.B) {
	if _, err := instancetypes.NewController(f.provider, f.cs.NodeClasses, f.cs.NodePoolState, f.cs.InstanceTypePublisher).Reconcile(options.ToContext(context.Background(), test.Options()), f.request); err != nil {
		b.Fatal(err)
	}
}

// instanceTypeSet returns n instance types of m offerings each, in m/3 zones of three capacity types, priced at price.
func instanceTypeSet(n, m int, price float64) []*cloudprovider.InstanceType {
	its := make([]*cloudprovider.InstanceType, n)
	for i := range its {
		offerings := make([]cloudprovider.Offering, m)
		for j := range offerings {
			offerings[j] = cloudprovider.Offering{
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					corev1.LabelTopologyZone: fmt.Sprintf("zone-%d", j/3),
					v1.CapacityTypeLabelKey:  []string{v1.CapacityTypeOnDemand, v1.CapacityTypeSpot, v1.CapacityTypeReserved}[j%3],
				}),
				Price: price + float64(i), Available: true, Compatible: true,
			}
		}
		its[i] = fakecp.NewInstanceType(fmt.Sprintf("instance-type-%d", i), fakecp.WithOfferings(offerings...))
	}
	return its
}

// BenchmarkInstanceTypePublish measures a publish of one NodeClass's n instance types of m offerings each: into empty
// stores (new), of the same set rebuilt by the provider (unchanged), and of the set with every price changed (repriced).
func BenchmarkInstanceTypePublish(b *testing.B) {
	for _, tc := range []struct{ n, m int }{{100, 6}, {800, 12}} {
		b.Run(fmt.Sprintf("instancetypes=%d/offerings=%d/new", tc.n, tc.m), func(b *testing.B) {
			f := newInstanceTypeFixture(b)
			sets := [2][]*cloudprovider.InstanceType{instanceTypeSet(tc.n, tc.m, 1), {}}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				// Alternate the set and the empty set, so that every other publish adds every entry; report both.
				f.provider.InstanceTypeList = sets[i%2]
				f.publish(b)
				i++
			}
		})
		b.Run(fmt.Sprintf("instancetypes=%d/offerings=%d/unchanged", tc.n, tc.m), func(b *testing.B) {
			f := newInstanceTypeFixture(b)
			f.provider.InstanceTypeList = instanceTypeSet(tc.n, tc.m, 1)
			f.publish(b)
			rebuilt := instanceTypeSet(tc.n, tc.m, 1)
			b.ReportAllocs()
			for b.Loop() {
				f.provider.InstanceTypeList = rebuilt
				f.publish(b)
			}
		})
		b.Run(fmt.Sprintf("instancetypes=%d/offerings=%d/repriced", tc.n, tc.m), func(b *testing.B) {
			f := newInstanceTypeFixture(b)
			sets := [2][]*cloudprovider.InstanceType{instanceTypeSet(tc.n, tc.m, 1), instanceTypeSet(tc.n, tc.m, 2)}
			f.provider.InstanceTypeList = sets[0]
			f.publish(b)
			b.ReportAllocs()
			i := 1
			for b.Loop() {
				f.provider.InstanceTypeList = sets[i%2]
				f.publish(b)
				i++
			}
		})
	}
}

// BenchmarkInstanceTypeRead measures a read of a NodePool's 800 instance types, as the provisioner reads them each
// scheduling pass, while the stores hold still (idle) and while a publish reprices every offering throughout
// (publishing), reporting the publishes that overlapped the reads.
func BenchmarkInstanceTypeRead(b *testing.B) {
	for _, publishing := range []bool{false, true} {
		b.Run(fmt.Sprintf("publishing=%t", publishing), func(b *testing.B) {
			f := newInstanceTypeFixture(b)
			sets := [2][]*cloudprovider.InstanceType{instanceTypeSet(800, 12, 1), instanceTypeSet(800, 12, 2)}
			f.provider.InstanceTypeList = sets[0]
			f.publish(b)
			var stop atomic.Bool
			var publishes atomic.Int64
			var wg sync.WaitGroup
			if publishing {
				wg.Go(func() {
					for i := 1; !stop.Load(); i++ {
						f.provider.InstanceTypeList = sets[i%2]
						f.publish(b)
						publishes.Add(1)
					}
				})
			}
			b.ReportAllocs()
			for b.Loop() {
				its, ok := f.cs.InstanceTypes.NodePool(f.nodePool)
				if !ok || len(its) != 800 {
					b.Fatalf("read %d instance types, synced %t", len(its), ok)
				}
			}
			stop.Store(true)
			wg.Wait()
			b.ReportMetric(float64(publishes.Load())/float64(b.N), "publishes/op")
		})
	}
}
