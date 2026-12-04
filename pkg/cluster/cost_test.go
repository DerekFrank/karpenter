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
	"strconv"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Cost", func() {
	var pool, pool2 *v1.NodePool
	var instanceType *cloudprovider.InstanceType
	var spot, onDemand *cloudprovider.Offering
	BeforeEach(func() {
		pool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "test-nodepool"}})
		pool2 = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "test-nodepool-2"}})
		spot = &cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1"}),
			Price:        1.50, Available: true, Compatible: true,
		}
		onDemand = &cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, corev1.LabelTopologyZone: "test-zone-1"}),
			Price:        3.00, Available: true, Compatible: true,
		}
		instanceType = &cloudprovider.InstanceType{Name: "test-instance", Offerings: []*cloudprovider.Offering{spot, onDemand},
			Requirements: scheduling.NewLabelRequirements(map[string]string{corev1.LabelInstanceTypeStable: "test-instance"})}
		cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{instanceType}
		ExpectApplied(ctx, env.Client, pool, pool2)
		ExpectInstanceTypesPublished(ctx, env.Client)
	})
	nodeClaimCost := func(s karpentercluster.State, nc *v1.NodeClaim) func() float64 {
		return func() float64 {
			e, _ := s.NodeClaims.Get(nc.Name, client.UnsafeDisableDeepCopy)
			return e.Derived.Cost
		}
	}
	nodePoolCost := func(s karpentercluster.State, np *v1.NodePool) func() float64 {
		return func() float64 { return s.NodePoolState.Fields(np.Name).Cost }
	}

	It("should price a NodeClaim at its offering, and sum its NodePool's NodeClaims", func() {
		spot1 := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		spot2 := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		od := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
		other := costNodeClaim(pool2, instanceType.Name, v1.CapacityTypeOnDemand)
		ExpectApplied(ctx, env.Client, spot1, spot2, od, other)
		Eventually(nodeClaimCost(cs, spot1)).Should(BeNumerically("~", 1.50, 1e-9))
		Eventually(nodeClaimCost(cs, od)).Should(BeNumerically("~", 3.00, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 6.00, 1e-9))
		Eventually(nodePoolCost(cs, pool2)).Should(BeNumerically("~", 3.00, 1e-9))
	})
	It("should take a deleted NodeClaim's cost out of its NodePool's", func() {
		spot1 := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		od := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
		ExpectApplied(ctx, env.Client, spot1, od)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.50, 1e-9))
		ExpectDeleted(ctx, env.Client, od)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 1.50, 1e-9))
		ExpectDeleted(ctx, env.Client, spot1)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0, 1e-9))
	})
	It("should move a NodeClaim's cost when its offering or its NodePool changes", func() {
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 1.50, 1e-9))
		nc.Labels[v1.CapacityTypeLabelKey] = v1.CapacityTypeOnDemand
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 3.00, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 3.00, 1e-9))
		nc.Labels[v1.NodePoolLabelKey] = pool2.Name
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0, 1e-9))
		Eventually(nodePoolCost(cs, pool2)).Should(BeNumerically("~", 3.00, 1e-9))
	})
	It("should cost nothing for a NodeClaim without a label that prices it, until it has it", func() {
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		delete(nc.Labels, corev1.LabelTopologyZone)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(func(g Gomega) {
			_, ok := cs.NodeClaims.Get(nc.Name)
			g.Expect(ok).To(BeTrue())
		}).Should(Succeed())
		Consistently(nodePoolCost(cs, pool)).Should(BeZero())
		nc.Labels[corev1.LabelTopologyZone] = "test-zone-1"
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 1.50, 1e-9))
	})
	It("should reprice NodeClaims when the provider publishes a new price", func() {
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 3.00, 1e-9))
		cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{{Name: instanceType.Name, Offerings: []*cloudprovider.Offering{
			spot, {Requirements: onDemand.Requirements, Price: 4.00, Available: true, Compatible: true},
		}}}
		ExpectInstanceTypesPublished(ctx, env.Client)
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 4.00, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.00, 1e-9))
	})
	It("should count an offering the provider doesn't have at nothing until it's published", func() {
		nc := costNodeClaim(pool, "unpublished-instance", v1.CapacityTypeSpot)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(func(g Gomega) {
			_, ok := cs.NodeClaims.Get(nc.Name)
			g.Expect(ok).To(BeTrue())
		}).Should(Succeed())
		Consistently(nodeClaimCost(cs, nc)).Should(BeZero())
		cloudProvider.InstanceTypeList = append(cloudProvider.InstanceTypeList, &cloudprovider.InstanceType{Name: "unpublished-instance", Offerings: []*cloudprovider.Offering{
			{Requirements: spot.Requirements, Price: 0.50, Available: true, Compatible: true},
		}})
		ExpectInstanceTypesPublished(ctx, env.Client)
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 0.50, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0.50, 1e-9))
	})
	It("should drop a deleted NodePool's cost with its entry", func() {
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 1.50, 1e-9))
		ExpectDeleted(ctx, env.Client, pool)
		Eventually(func() bool {
			for name := range cs.NodePoolState.List(client.UnsafeDisableDeepCopy) {
				if name == pool.Name {
					return true
				}
			}
			return false
		}).Should(BeFalse())
	})
	Context("NodeOverlays", func() {
		var gated karpentercluster.State
		var overlays *nodeoverlay.Controller
		BeforeEach(func() {
			ctx := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
			gated = karpentercluster.New(ctx, env.Clock, env.Overlay, cloudProvider, karpentercluster.WithSources(env.Sources))
			DeferCleanup(gated.Close)
			UseInstanceTypeFeed(gated, cloudProvider)
			overlays = nodeoverlay.NewController(env.Clock, env.Overlay, gated.NodeOverlays, gated.NodePoolState, gated.NodeClasses, gated.InstanceTypes, gated.Adjustments)
			ExpectInstanceTypesPublished(ctx, env.Client)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
		})
		It("should apply an overlay's price adjustment, and follow the NodePool its condition selects on", func() {
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, nc)
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 1.50, 1e-9))
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements:    []v1alpha1.NodeSelectorRequirement{{Key: "team", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
				PriceAdjustment: new("+2.5"),
				Weight:          new(int32(10000)),
			}})
			ExpectApplied(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			// The NodePool doesn't carry the label the overlay selects on.
			Consistently(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 1.50, 1e-9))
			pool.Spec.Template.Labels = map[string]string{"team": "a"}
			ExpectApplied(ctx, env.Client, pool)
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 4.00, 1e-9))
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 4.00, 1e-9))
			// A change of the overlay's price reprices the NodeClaims of the offering it adjusts.
			overlay.Spec.PriceAdjustment = new("+1")
			ExpectApplied(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 2.50, 1e-9))
			pool.Spec.Template.Labels = map[string]string{"team": "b"}
			ExpectApplied(ctx, env.Client, pool)
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 1.50, 1e-9))
		})
		It("should apply an overlay that selects on no NodePool to every NodePool's NodeClaims", func() {
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			other := costNodeClaim(pool2, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, nc, other)
			ExpectApplied(ctx, env.Client, test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{instanceType.Name}}},
				Price:        new("0.25"),
				Weight:       new(int32(10)),
			}}))
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 0.25, 1e-9))
			Eventually(nodePoolCost(gated, pool2)).Should(BeNumerically("~", 0.25, 1e-9))
		})
	})
	Context("NodeClaimPriceProvider", func() {
		const priceAnnotation = "karpenter.test.sh/launch-price"
		BeforeEach(func() {
			cloudprovider.SetNodeClaimPriceProvider(annotationPricer{key: priceAnnotation})
			DeferCleanup(test.ResetNodeClaimPriceProvider)
		})
		It("should price a NodeClaim at the price the provider gives for it alone, whatever its offering costs", func() {
			annotated := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
			annotated.Annotations = map[string]string{priceAnnotation: "0.75"}
			unannotated := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
			ExpectApplied(ctx, env.Client, annotated, unannotated)
			Eventually(nodeClaimCost(cs, annotated)).Should(BeNumerically("~", 0.75, 1e-9))
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 3.75, 1e-9))
			cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{{Name: instanceType.Name, Offerings: []*cloudprovider.Offering{
				spot, {Requirements: onDemand.Requirements, Price: 4.00, Available: true, Compatible: true},
			}}}
			ExpectInstanceTypesPublished(ctx, env.Client)
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.75, 1e-9))
			ExpectDeleted(ctx, env.Client, annotated)
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.00, 1e-9))
		})
	})
	It("should match a recount of its NodeClaims after concurrent creates and deletes", func() {
		const writers, perWriter = 5, 6
		var wg sync.WaitGroup
		var mu sync.Mutex
		var failures []error
		for w := range writers {
			wg.Go(func() {
				for i := range perWriter {
					nc := costNodeClaim(pool, instanceType.Name, []string{v1.CapacityTypeSpot, v1.CapacityTypeOnDemand}[i%2])
					nc.Name = fmt.Sprintf("cost-%d-%d", w, i)
					err := env.Client.Create(ctx, nc)
					if err == nil && i%3 == 0 {
						err = env.Client.Delete(ctx, nc)
					}
					if err != nil {
						mu.Lock()
						failures = append(failures, err)
						mu.Unlock()
					}
				}
			})
		}
		wg.Wait()
		Expect(failures).To(BeEmpty())
		Eventually(func(g Gomega) {
			nodeClaims := &v1.NodeClaimList{}
			g.Expect(env.Client.List(ctx, nodeClaims)).To(Succeed())
			want := 0.0
			for _, nc := range nodeClaims.Items {
				want += map[string]float64{v1.CapacityTypeSpot: 1.50, v1.CapacityTypeOnDemand: 3.00}[nc.Labels[v1.CapacityTypeLabelKey]]
			}
			g.Expect(nodePoolCost(cs, pool)()).To(BeNumerically("~", want, 1e-9))
		}).Should(Succeed())
	})
})

// costNodeClaim returns a NodeClaim of the NodePool, priced by the instance type's offering of the capacity type in
// test-zone-1.
func costNodeClaim(np *v1.NodePool, instanceType, capacityType string) *v1.NodeClaim {
	return test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
		v1.NodePoolLabelKey:            np.Name,
		corev1.LabelInstanceTypeStable: instanceType,
		v1.CapacityTypeLabelKey:        capacityType,
		corev1.LabelTopologyZone:       "test-zone-1",
	}}})
}

// annotationPricer prices a NodeClaim by a price annotation, and otherwise by its offering.
type annotationPricer struct {
	cloudprovider.DefaultNodeClaimPriceProvider
	key string
}

func (p annotationPricer) NodeClaimPrice(ctx context.Context, nodeClaim *v1.NodeClaim, instanceType *cloudprovider.InstanceType) (float64, bool) {
	if price, err := strconv.ParseFloat(nodeClaim.Annotations[p.key], 64); err == nil {
		return price, true
	}
	return p.DefaultNodeClaimPriceProvider.NodeClaimPrice(ctx, nodeClaim, instanceType)
}
