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
	"sync/atomic"
	"time"

	"github.com/go-logr/zapr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakeclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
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
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{instanceType})
		ExpectApplied(ctx, env.Client, pool, pool2)
	})
	nodeClaimCost := func(s karpentercluster.State, nc *v1.NodeClaim) func() float64 {
		return func() float64 {
			e, _ := s.NodeClaims.Get(nc.Name)
			return e.Derived.Cost
		}
	}
	nodePoolCost := func(s karpentercluster.State, np *v1.NodePool) func() float64 {
		return func() float64 { return statetest.DerivedOf(s.NodePools.Reader, np.Name).Cost.PerHour() }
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
	It("should reprice a NodeClaim, a plain Deriver of the offerings, by the time the provider's setter that fed them returns", func() {
		// The setter resolves the NodeClass on this goroutine, the offering store follows the source's notification on
		// it, and runs the NodeClaims' cost Deriver before it returns: the goroutine that fed the source reads its
		// own write in the derived field, with no Eventually.
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 1.50, 1e-9))
		for i := range 20 {
			price := 2.0 + float64(i)
			repriced := *spot
			repriced.Price = price
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{{Name: instanceType.Name, Requirements: instanceType.Requirements,
				Offerings: []*cloudprovider.Offering{&repriced, onDemand}}})
			Expect(nodeClaimCost(cs, nc)()).To(BeNumerically("~", price, 1e-9))
			Expect(nodePoolCost(cs, pool)()).To(BeNumerically("~", price, 1e-9))
		}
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
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{{Name: instanceType.Name, Offerings: []*cloudprovider.Offering{
			spot, {Requirements: onDemand.Requirements, Price: 4.00, Available: true, Compatible: true},
		}}})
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
		cloudProvider.SetInstanceTypes(append(cloudProvider.InstanceTypeList(), &cloudprovider.InstanceType{Name: "unpublished-instance", Offerings: []*cloudprovider.Offering{
			{Requirements: spot.Requirements, Price: 0.50, Available: true, Compatible: true},
		}}))
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 0.50, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0.50, 1e-9))
	})
	Context("Logging", func() {
		// The specs build cluster state over sources, with a logger that records what it logs, and publish the NodeClass's
		// instance types, as the feed does, so that the NodeClaims priced as them are priced.
		var logs *observer.ObservedLogs
		var srcs *statetest.Objects
		var published karpentercluster.State
		var ref v1.NodeClassReference
		BeforeEach(func() {
			var core zapcore.Core
			core, logs = observer.New(zapcore.InfoLevel)
			ctx := options.ToContext(log.IntoContext(ctx, zapr.NewLogger(zap.New(core))), test.Options())
			srcs = statetest.NewObjects()
			published = karpentercluster.New(ctx, fakeclock.NewFakeClock(time.Now()), srcs.Client(karpentercluster.Kinds(ctx)...), cloudProvider)
			DeferCleanup(published.Close)
			ref = *test.NodeClaim().Spec.NodeClassRef
			srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
			Expect(karpentercluster.Publish(published, ref, cloudprovider.InstanceTypes{instanceType})).To(Succeed())
		})
		errorLogs := func() []observer.LoggedEntry { return logs.FilterLevelExact(zapcore.ErrorLevel).All() }
		It("should log nothing for a NodeClaim whose instance type its NodeClass's instance types drop", func() {
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
			nc.Name = "dropped"
			srcs.Put(nc)
			Expect(nodeClaimCost(published, nc)()).To(BeNumerically("~", 3.00, 1e-9))
			// The provider drops a NodeClass's instance types once it's gone, which can reach the NodeClaim before the
			// NodeClass's removal does.
			karpentercluster.Drop(published, ref)
			e, _ := published.NodeClaims.Get(nc.Name)
			Expect(e.Derived.Cost).To(BeZero())
			Expect(errorLogs()).To(BeEmpty())
		})
		It("should log, once, an offering its published instance type doesn't have", func() {
			for i := range 2 {
				nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeReserved)
				nc.Name = fmt.Sprintf("unoffered-%d", i)
				srcs.Put(nc)
				Expect(nodeClaimCost(published, nc)()).To(BeZero())
			}
			Expect(errorLogs()).To(HaveLen(1))
			Expect(errorLogs()[0].Message).To(ContainSubstring("offering price unknown"))
		})
	})
	It("should return a NodePool's cost to exactly zero once the NodeClaims it summed are gone", func() {
		// 0.1 + 0.2 - 0.1 - 0.2 isn't 0 in float64.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{{Name: instanceType.Name, Requirements: instanceType.Requirements, Offerings: []*cloudprovider.Offering{
			{Requirements: spot.Requirements, Price: 0.1, Available: true, Compatible: true},
			{Requirements: onDemand.Requirements, Price: 0.2, Available: true, Compatible: true},
		}}})
		cheap := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		dear := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
		ExpectApplied(ctx, env.Client, cheap, dear)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0.3, 1e-9))
		ExpectDeleted(ctx, env.Client, cheap)
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 0.2, 1e-9))
		ExpectDeleted(ctx, env.Client, dear)
		Eventually(nodePoolCost(cs, pool)).Should(Equal(0.0))
	})
	It("should price a reserved NodeClaim at its own reservation's offering", func() {
		reserved := func(id string, price float64) *cloudprovider.Offering {
			return &cloudprovider.Offering{Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey: v1.CapacityTypeReserved, corev1.LabelTopologyZone: "test-zone-1", cloudprovider.ReservationIDLabel: id,
			}), Price: price, Available: true, Compatible: true, ReservationCapacity: 1}
		}
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{{Name: instanceType.Name, Requirements: instanceType.Requirements,
			Offerings: []*cloudprovider.Offering{reserved("r-cheap", 0.25), reserved("r-dear", 0.75)}}})
		cheap := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeReserved)
		cheap.Labels[cloudprovider.ReservationIDLabel] = "r-cheap"
		dear := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeReserved)
		dear.Labels[cloudprovider.ReservationIDLabel] = "r-dear"
		ExpectApplied(ctx, env.Client, cheap, dear)
		Eventually(nodeClaimCost(cs, cheap)).Should(BeNumerically("~", 0.25, 1e-9))
		Eventually(nodeClaimCost(cs, dear)).Should(BeNumerically("~", 0.75, 1e-9))
		Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 1.00, 1e-9))
	})
	It("should keep pricing a NodeClaim at its NodeClass's published instance types while its new generation isn't resolved", func() {
		nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
		ExpectApplied(ctx, env.Client, nc)
		Eventually(nodeClaimCost(cs, nc)).Should(BeNumerically("~", 1.50, 1e-9))
		nodeClass := test.DefaultNodeClass()
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(nodeClass), nodeClass)).To(Succeed())
		// The provider stays at the published generation, so the instance types it published stay while the NodeClass's
		// new generation isn't resolved, and price the NodeClaims priced as them.
		cloudProvider.SetObservedGeneration(nodeClass.Name, nodeClass.Generation)
		nodeClass.Spec.Tags = map[string]string{"republish": test.RandomName()}
		ExpectApplied(ctx, env.Client, nodeClass)
		Eventually(func() instancetype.Readiness {
			return instancetype.ReadinessOf(cs.InstanceTypes, *pool.Spec.Template.Spec.NodeClassRef)
		}).Should(Equal(instancetype.Failed))
		Expect(nodeClaimCost(cs, nc)()).To(BeNumerically("~", 1.50, 1e-9))
		Expect(nodePoolCost(cs, pool)()).To(BeNumerically("~", 1.50, 1e-9))
		cloudProvider.ClearObservedGeneration(nodeClass.Name)
		Eventually(func() instancetype.Readiness {
			return instancetype.ReadinessOf(cs.InstanceTypes, *pool.Spec.Template.Spec.NodeClassRef)
		}).Should(Equal(instancetype.Current))
		Expect(nodeClaimCost(cs, nc)()).To(BeNumerically("~", 1.50, 1e-9))
		Expect(nodePoolCost(cs, pool)()).To(BeNumerically("~", 1.50, 1e-9))
	})
	Context("NodeOverlays", func() {
		var gated karpentercluster.State
		var overlays *nodeoverlay.Controller
		BeforeEach(func() {
			ctx := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
			gated = NewClusterState(ctx, env, cloudProvider)
			overlays = nodeoverlay.NewController(gated.NodeOverlays, gated.NodeOverlayWriters.Validation, gated.NodePools.Reader, gated.InstanceTypes, gated.Adjustments)
			ExpectRegistered(ctx, env, overlays)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
		})
		It("should apply an overlay's price adjustment by the NodeClaim's own labels, which carry its NodePool's", func() {
			plain := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, plain)
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 1.50, 1e-9))
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements:    []v1alpha1.NodeSelectorRequirement{{Key: "team", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
				PriceAdjustment: new("+2.5"),
				Weight:          new(int32(10000)),
			}})
			ExpectApplied(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			// A NodeClaim launched before the NodePool carried the label stays at its base price.
			Consistently(nodeClaimCost(gated, plain)).Should(BeNumerically("~", 1.50, 1e-9))
			pool.Spec.Template.Labels = map[string]string{"team": "a"}
			ExpectApplied(ctx, env.Client, pool)
			Consistently(nodeClaimCost(gated, plain)).Should(BeNumerically("~", 1.50, 1e-9), "a NodePool's later labels don't reprice its NodeClaims")
			// One launched from the NodePool since carries the label.
			labeled := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, labeled)
			Eventually(nodeClaimCost(gated, labeled)).Should(BeNumerically("~", 4.00, 1e-9))
			Eventually(nodePoolCost(gated, pool)).Should(BeNumerically("~", 5.50, 1e-9))
			// A change of the overlay's price reprices the NodeClaims of the offering it adjusts.
			overlay.Spec.PriceAdjustment = new("+1")
			ExpectApplied(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(nodeClaimCost(gated, labeled)).Should(BeNumerically("~", 2.50, 1e-9))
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
		It("should keep pricing a NodeClaim while its NodeClass's NodeOverlays aren't evaluated against its new instance types", func() {
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, nc)
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 1.50, 1e-9))
			ref := *pool.Spec.Template.Spec.NodeClassRef
			// Instance types of a new shape leave the overlays unevaluated, and the NodeClaim priced as it was.
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{instanceType, fake.NewInstanceType("added")})
			Expect(instancetype.ReadinessOf(gated.InstanceTypes, ref)).To(Equal(instancetype.Pending))
			Consistently(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 1.50, 1e-9))
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Expect(instancetype.ReadinessOf(gated.InstanceTypes, ref)).To(Equal(instancetype.Current))
			Expect(nodeClaimCost(gated, nc)()).To(BeNumerically("~", 1.50, 1e-9))
		})
		It("should price a NodeClaim by the overlay its own labels meet, whether or not its NodePool exists", func() {
			late := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "late-nodepool"}})
			late.Spec.Template.Labels = map[string]string{"team": "a"}
			ExpectApplied(ctx, env.Client, test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements:    []v1alpha1.NodeSelectorRequirement{{Key: "team", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
				PriceAdjustment: new("+2.5"),
				Weight:          new(int32(10000)),
			}}))
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			nc := costNodeClaim(late, instanceType.Name, v1.CapacityTypeSpot)
			ExpectApplied(ctx, env.Client, nc)
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 4.00, 1e-9), "priced before its NodePool exists")
			ExpectApplied(ctx, env.Client, late)
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 4.00, 1e-9))
			Eventually(nodePoolCost(gated, late)).Should(BeNumerically("~", 4.00, 1e-9))
		})
		It("should cost nothing under a fixed price overlay for a NodeClaim without a label that prices it", func() {
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			delete(nc.Labels, corev1.LabelTopologyZone)
			ExpectApplied(ctx, env.Client, nc, test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{instanceType.Name}}},
				Price:        new("0.25"),
				Weight:       new(int32(10)),
			}}))
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(func(g Gomega) {
				_, ok := gated.NodeClaims.Get(nc.Name)
				g.Expect(ok).To(BeTrue())
			}).Should(Succeed())
			Consistently(nodeClaimCost(gated, nc)).Should(BeZero())
			Consistently(nodePoolCost(gated, pool)).Should(BeZero())
		})
		It("should return to the base price once the overlay is gone, and read no NodePool", func() {
			// A recompute after the price is set prices the NodeClaim at it.
			var price atomic.Pointer[float64]
			cloudprovider.SetNodeClaimPriceProvider(settablePricer{price: &price})
			DeferCleanup(test.ResetNodeClaimPriceProvider)
			pool.Spec.Template.Labels = map[string]string{"team": "a"}
			ExpectApplied(ctx, env.Client, pool)
			nc := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeSpot)
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{
				Requirements:    []v1alpha1.NodeSelectorRequirement{{Key: "team", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
				PriceAdjustment: new("+2.5"),
				Weight:          new(int32(10000)),
			}})
			ExpectApplied(ctx, env.Client, nc, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 4.00, 1e-9))
			ExpectDeleted(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, overlays, client.ObjectKey{})
			Eventually(nodeClaimCost(gated, nc)).Should(BeNumerically("~", 1.50, 1e-9))
			price.Store(new(9.0))
			pool.Spec.Template.Labels = map[string]string{"team": "b"}
			ExpectApplied(ctx, env.Client, pool)
			Consistently(nodeClaimCost(gated, nc), time.Second).Should(BeNumerically("~", 1.50, 1e-9), "a NodePool change, want no recompute")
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
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{{Name: instanceType.Name, Offerings: []*cloudprovider.Offering{
				spot, {Requirements: onDemand.Requirements, Price: 4.00, Available: true, Compatible: true},
			}}})
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.75, 1e-9))
			ExpectDeleted(ctx, env.Client, annotated)
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 4.00, 1e-9))
		})
		It("should price a NodeClaim the provider prices alone, and keep an offering-priced one, while its NodeClass's new generation isn't resolved", func() {
			annotated := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
			annotated.Annotations = map[string]string{priceAnnotation: "0.75"}
			unannotated := costNodeClaim(pool, instanceType.Name, v1.CapacityTypeOnDemand)
			ExpectApplied(ctx, env.Client, annotated, unannotated)
			Eventually(nodePoolCost(cs, pool)).Should(BeNumerically("~", 3.75, 1e-9))
			nodeClass := test.DefaultNodeClass()
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(nodeClass), nodeClass)).To(Succeed())
			cloudProvider.SetObservedGeneration(nodeClass.Name, nodeClass.Generation)
			nodeClass.Spec.Tags = map[string]string{"republish": test.RandomName()}
			ExpectApplied(ctx, env.Client, nodeClass)
			Eventually(func() instancetype.Readiness {
				return instancetype.ReadinessOf(cs.InstanceTypes, *pool.Spec.Template.Spec.NodeClassRef)
			}).Should(Equal(instancetype.Failed))
			// The offering-priced NodeClaim keeps the price of the instance types held; the provider-priced one is its own.
			Consistently(nodeClaimCost(cs, unannotated)).Should(BeNumerically("~", 3.00, 1e-9))
			Expect(nodeClaimCost(cs, annotated)()).To(BeNumerically("~", 0.75, 1e-9))
			Expect(nodePoolCost(cs, pool)()).To(BeNumerically("~", 3.75, 1e-9))
		})
	})
})

// costNodeClaim returns a NodeClaim launched from np, priced by the instance type's offering of the capacity type in
// test-zone-1. It carries np's template labels, as a NodeClaim created from its NodePool's template does.
func costNodeClaim(np *v1.NodePool, instanceType, capacityType string) *v1.NodeClaim {
	return test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: lo.Assign(np.Spec.Template.Labels, map[string]string{
		v1.NodePoolLabelKey:            np.Name,
		corev1.LabelInstanceTypeStable: instanceType,
		v1.CapacityTypeLabelKey:        capacityType,
		corev1.LabelTopologyZone:       "test-zone-1",
	})}})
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

// settablePricer prices every NodeClaim at the price it holds, once one is set, and otherwise leaves it to its offering.
type settablePricer struct {
	cloudprovider.DefaultNodeClaimPriceProvider
	price *atomic.Pointer[float64]
}

func (p settablePricer) NodeClaimPrice(ctx context.Context, nodeClaim *v1.NodeClaim, instanceType *cloudprovider.InstanceType) (float64, bool) {
	if price := p.price.Load(); price != nil {
		return *price, true
	}
	return p.DefaultNodeClaimPriceProvider.NodeClaimPrice(ctx, nodeClaim, instanceType)
}
