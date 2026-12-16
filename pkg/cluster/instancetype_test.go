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
	"errors"
	"sync/atomic"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/offering"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// The specs reconcile the feed under test themselves, against cluster state no env-run feed publishes into.
var _ = Describe("InstanceTypes", withoutInstanceTypeFeed, func() {
	var ref v1.NodeClassReference
	var nodeClass *testv1alpha1.TestNodeClass
	BeforeEach(func() {
		ref = *nodePool.Spec.Template.Spec.NodeClassRef
		nodeClass = &testv1alpha1.TestNodeClass{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: ref.Name}, nodeClass)).To(Succeed())
	})
	// publish reconciles the feed for the suite's NodeClass, as the manager does once a change wakes it.
	publish := func() reconcile.Result {
		GinkgoHelper()
		result, err := feedOf(cs).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).ToNot(HaveOccurred())
		return result
	}
	names := func(its cloudprovider.InstanceTypes) []string {
		return lo.Map(its, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
	}
	It("should publish a NodeClass's instance types and offerings entry by entry, then its status at its generation", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b"), fake.NewInstanceType("a")})
		Expect(publish()).To(Equal(reconcile.Result{}), "nothing polls: the source notifies what changes out of band")

		Expect(names(instancetype.NodeClass(cs.InstanceTypes, ref))).To(Equal([]string{"a", "b"}))
		e, ok := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, InstanceType: "a"})
		Expect(ok).To(BeTrue())
		count := 0
		for k := range offeringsOf(cs, instancetype.Key{NodeClass: ref, InstanceType: "a"}) {
			Expect(k.InstanceType).To(Equal("a"))
			count++
		}
		Expect(count).To(Equal(len(e.Object.Offerings)))
		st, ok := cs.InstanceTypes.Statuses.Get(ref)
		Expect(ok).To(BeTrue())
		Expect(st.Object.Generation).To(Equal(nodeClass.Generation))
		Expect(st.Object.UID).To(Equal(nodeClass.UID))
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current))
	})
	It("should not read a recreated NodeClass as published until its new generation is", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current))
		uid, generation := nodeClass.UID, nodeClass.Generation

		ExpectDeleted(ctx, env.Client, nodeClass)
		Eventually(func() bool { _, ok := nodeclass.Get(cs.NodeClasses, ref); return ok }).Should(BeFalse())
		recreated := test.DefaultNodeClass()
		ExpectApplied(ctx, env.Client, recreated)
		Eventually(func() types.UID {
			e, ok := nodeclass.Get(cs.NodeClasses, ref)
			if !ok {
				return ""
			}
			return e.Object.GetUID()
		}).ShouldNot(Or(BeEmpty(), Equal(uid)))
		nc, _ := nodeclass.Get(cs.NodeClasses, ref)
		// The recreated NodeClass starts at the generation its predecessor was published at.
		Expect(nc.Object.GetGeneration()).To(Equal(generation))
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Pending), "the status is its predecessor's, by UID")

		publish()
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current))
		st, _ := cs.InstanceTypes.Statuses.Get(ref)
		Expect(st.Object.UID).To(Equal(nc.Object.GetUID()))
	})
	It("should hold the provider's set at the generation it observed, and read it Failed until it observes the NodeClass's", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		// The provider falls behind first: a setter resolves the NodeClass again as it returns.
		cloudProvider.SetObservedGeneration(ref.Name, nodeClass.Generation-1)
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		result, err := feedOf(cs).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).ToNot(HaveOccurred(), "a lagging provider is no failure")
		Expect(result.Requeue).To(BeTrue()) //nolint:staticcheck // the controller asks again with backoff

		Expect(names(instancetype.NodeClass(cs.InstanceTypes, ref))).To(Equal([]string{"b"}))
		st, _ := cs.InstanceTypes.Statuses.Get(ref)
		Expect(st.Object.ObservedGeneration).To(Equal(nodeClass.Generation - 1))
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Failed))

		cloudProvider.ClearObservedGeneration(ref.Name)
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current))
	})
	It("should drop the entries a set no longer has, and publish an empty set", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a"), fake.NewInstanceType("b")})
		publish()
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		publish()
		Expect(names(instancetype.NodeClass(cs.InstanceTypes, ref))).To(Equal([]string{"b"}))
		for range offeringsOf(cs, instancetype.Key{NodeClass: ref, InstanceType: "a"}) {
			Fail("an offering of a dropped instance type remains")
		}

		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{})
		publish()
		Expect(instancetype.NodeClass(cs.InstanceTypes, ref)).To(BeEmpty())
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current), "an empty set is published")
		for range cs.InstanceTypes.Offerings.List() {
			Fail("an offering remains")
		}
	})
	It("should drop the offerings an instance type no longer has, and hold those it gained", func() {
		inZones := func(zones ...string) *cloudprovider.InstanceType {
			return fake.NewInstanceType("a", fake.WithOfferings(lo.Map(zones, func(zone string, _ int) cloudprovider.Offering {
				return cloudprovider.Offering{Requirements: scheduling.NewLabelRequirements(map[string]string{
					corev1.LabelTopologyZone: zone, v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand,
				}), Price: 1, Available: true, Compatible: true}
			})...))
		}
		zonesOf := func() []string {
			GinkgoHelper()
			var zones []string
			for _, e := range offeringsOf(cs, instancetype.Key{NodeClass: ref, InstanceType: "a"}) {
				zones = append(zones, e.Object.Requirements.Get(corev1.LabelTopologyZone).Any())
			}
			return zones
		}
		for _, zones := range [][]string{{"zone-1", "zone-2"}, {"zone-2", "zone-3"}, {"zone-3"}, {"zone-1", "zone-2", "zone-3"}} {
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{inZones(zones...)})
			publish()
			Expect(zonesOf()).To(ConsistOf(zones), "the offerings of the instance type the provider holds, and no other")
		}
	})
	It("should hold every entry a resolution changes, with its offerings, by the time its status is notified", func() {
		// A provider whose instance types are a of the NodeClass's first generation, and b of any later one.
		first := nodeClass.Generation
		provider := &changingProvider{CloudProvider: cloudProvider}
		provider.offerings = offering.NewSource(func(_ context.Context, nc client.Object) (cloudprovider.InstanceTypes, int64, error) {
			if nc.GetGeneration() == first {
				return cloudprovider.InstanceTypes{fake.NewInstanceType("a")}, nc.GetGeneration(), nil
			}
			return cloudprovider.InstanceTypes{fake.NewInstanceType("b")}, nc.GetGeneration(), nil
		})
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider)
		DeferCleanup(s.Close)
		observe := func() {
			GinkgoHelper()
			Expect(lo.Must(karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}))).To(Equal(reconcile.Result{}))
		}
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		observe()
		Expect(names(instancetype.NodeClass(s.InstanceTypes, ref))).To(Equal([]string{"a"}))

		var next atomic.Int64
		var statuses, early atomic.Int64
		stop := statetest.Notified(state.WakeSource(nil, s.InstanceTypes.Statuses.Source(nil)), func(reconcile.Request) {
			if st, ok := s.InstanceTypes.Statuses.Get(ref); !ok || st.Object.Generation != next.Load() {
				return
			}
			statuses.Add(1)
			_, hasA := s.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, InstanceType: "a"})
			_, hasB := s.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, InstanceType: "b"})
			if hasA || !hasB || len(offeringsOf(s, instancetype.Key{NodeClass: ref, InstanceType: "b"})) == 0 {
				early.Add(1)
			}
		})
		defer stop()
		nodeClass.Spec.Tags = map[string]string{"generation": "next"}
		ExpectApplied(ctx, env.Client, nodeClass)
		next.Store(nodeClass.Generation)
		Eventually(func() int64 {
			e, _ := nodeclass.Get(s.NodeClasses, ref)
			return e.Object.GetGeneration()
		}).Should(Equal(nodeClass.Generation))
		observe()
		Expect(statuses.Load()).ToNot(BeZero(), "the status of the new generation is notified")
		Expect(early.Load()).To(BeZero(), "no status of the new generation is notified before the entries it reports")
		Expect(names(instancetype.NodeClass(s.InstanceTypes, ref))).To(Equal([]string{"b"}))
		Expect(instancetype.ReadinessOf(s.InstanceTypes, ref)).To(Equal(instancetype.Current))
	})
	It("should change nothing and notify no one for a set equal to the one it holds", func() {
		resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(resources))})
		publish()
		before, _ := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, InstanceType: "a"})
		var changes atomic.Int64
		stop := statetest.Notified(state.WakeSource(nil, cs.InstanceTypes.InstanceTypes.Source(nil), cs.InstanceTypes.Offerings.Source(nil)), func(reconcile.Request) {
			changes.Add(1)
		})
		defer stop()

		// The provider rebuilds the instance type unchanged.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(resources))})
		publish()
		Expect(changes.Load()).To(BeZero())
		after, _ := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, InstanceType: "a"})
		Expect(after.Object).To(BeIdenticalTo(before.Object), "the stored instance type, and what it caches, stays")
	})
	It("should keep the published set when the provider fails", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		cloudProvider.SetErrorForNodeClass(ref.Name, errors.New("unavailable"))
		_, err := feedOf(cs).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).To(HaveOccurred())
		Expect(names(instancetype.NodeClass(cs.InstanceTypes, ref))).To(Equal([]string{"a"}))
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Failed))
	})
	It("should hold an offering a Create found without capacity unavailable, and a reservation it launched into consumed, as Create returns", func() {
		zoneOf := func(zone, capacityType string, price float64, extra map[string]string) cloudprovider.Offering {
			return cloudprovider.Offering{Requirements: scheduling.NewLabelRequirements(lo.Assign(map[string]string{
				corev1.LabelTopologyZone: zone, v1.CapacityTypeLabelKey: capacityType}, extra)), Price: price, Available: true, Compatible: true}
		}
		reserved := zoneOf("test-zone-1", v1.CapacityTypeReserved, 0.5, map[string]string{cloudprovider.ReservationIDLabel: "r-1"})
		reserved.ReservationCapacity = 1
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithOfferings(
			reserved, zoneOf("test-zone-1", v1.CapacityTypeOnDemand, 1, nil), zoneOf("test-zone-2", v1.CapacityTypeOnDemand, 2, nil)))})
		publish()
		offeringOf := func(zone, capacityType string) *cloudprovider.Offering {
			GinkgoHelper()
			for _, e := range offeringsOf(cs, instancetype.Key{NodeClass: ref, InstanceType: "a"}) {
				if o := e.Object.Offering; o.Zone() == zone && o.CapacityType() == capacityType {
					return o
				}
			}
			Fail("no offering of " + zone + " " + capacityType)
			return nil
		}
		nodeClaim := func(capacityType string) *v1.NodeClaim {
			return test.NodeClaim(v1.NodeClaim{Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}},
				{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"}},
				{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{capacityType}},
			}}})
		}

		// A launch into the reservation consumes it, in cluster state, as Create returns.
		Expect(offeringOf("test-zone-1", v1.CapacityTypeReserved).ReservationCapacity).To(Equal(1))
		_, err := cloudProvider.Create(ctx, nodeClaim(v1.CapacityTypeReserved))
		Expect(err).ToNot(HaveOccurred())
		Expect(offeringOf("test-zone-1", v1.CapacityTypeReserved).ReservationCapacity).To(BeZero())

		// An ICE makes the offering unavailable, in cluster state, as Create returns: a pass that reads the offerings
		// after it won't choose it again.
		cloudProvider.SetInsufficientCapacity("a", "test-zone-1", v1.CapacityTypeOnDemand)
		Expect(offeringOf("test-zone-1", v1.CapacityTypeOnDemand).Available).To(BeTrue())
		_, err = cloudProvider.Create(ctx, nodeClaim(v1.CapacityTypeOnDemand))
		Expect(cloudprovider.IsInsufficientCapacityError(err)).To(BeTrue())
		Expect(offeringOf("test-zone-1", v1.CapacityTypeOnDemand).Available).To(BeFalse())
		Expect(offeringOf("test-zone-2", v1.CapacityTypeOnDemand).Available).To(BeTrue(), "an offering the ICE didn't name stays available")
		Expect(instancetype.ReadinessOf(cs.InstanceTypes, ref)).To(Equal(instancetype.Current))
	})
	It("should fail, rather than leave pending, a NodeClass whose provider panics", func() {
		provider := newChangingProvider(func() { panic("provider bug") })
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider)
		DeferCleanup(s.Close)
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		_, err := karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).To(HaveOccurred())
		Expect(instancetype.ReadinessOf(s.InstanceTypes, ref)).To(Equal(instancetype.Failed))
	})
	It("should not read as Current a NodeClass whose spec changed during the provider's read, until it's resolved again", func() {
		provider := newChangingProvider(func() {
			stored := nodeClass.DeepCopy()
			nodeClass.Spec.Tags = lo.Assign(nodeClass.Spec.Tags, map[string]string{"changed": test.RandomName()})
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		})
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider)
		DeferCleanup(s.Close)
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		generation := nodeClass.Generation
		Expect(lo.Must(karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}))).To(Equal(reconcile.Result{}))
		Eventually(func() int64 { nc, _ := nodeclass.Get(s.NodeClasses, ref); return nc.Object.GetGeneration() }).Should(BeNumerically(">", generation))
		st, _ := s.InstanceTypes.Statuses.Get(ref)
		Expect(st.Object.Generation).To(Equal(generation), "the status is of the generation the provider read")
		Expect(instancetype.ReadinessOf(s.InstanceTypes, ref)).To(Equal(instancetype.Pending))
		// The change woke the controller again; this time the NodeClass holds still.
		provider.change.Store(nil)
		Expect(lo.Must(karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}))).To(Equal(reconcile.Result{}))
		Expect(instancetype.ReadinessOf(s.InstanceTypes, ref)).To(Equal(instancetype.Current))
	})
	Context("NodePool", func() {
		var s karpentercluster.State
		BeforeEach(func() {
			gated := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
			s = karpentercluster.New(gated, env.Clock, env.Overlay, cloudProvider)
			DeferCleanup(s.Close)
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}))})
			Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
			Expect(lo.Must(feedOf(s).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})).Requeue).To(BeFalse()) //nolint:staticcheck // publishes once
		})
		key := func() instancetype.Key {
			return instancetype.Key{NodeClass: ref, InstanceType: "a"}
		}
		It("should wait for the NodeClass's overlays to be evaluated with the NodeOverlay feature gate", func() {
			_, readiness := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(readiness).To(Equal(instancetype.Pending))
			evaluate(s, ref)
			its, readiness := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(readiness).To(Equal(instancetype.Current))
			Expect(its[0]).To(BeIdenticalTo(cloudProvider.InstanceTypeList()[0]), "an instance type no overlay adjusts is the provider's own")
		})
		It("should report a published NodeClass pending, and wake on its evaluation, until its overlays are evaluated", func() {
			var wakes atomic.Int64
			DeferCleanup(statetest.Notified(instancetype.ReadinessSource(s.InstanceTypes), func(reconcile.Request) { wakes.Add(1) }))
			Expect(instancetype.ReadinessOfNodePool(s.InstanceTypes, nodePool)).To(Equal(instancetype.Pending))
			_, pending := instancetype.Awaiting(s.InstanceTypes, []*v1.NodePool{nodePool})
			Expect(pending).To(BeTrue())

			before := wakes.Load()
			evaluate(s, ref)
			Expect(instancetype.ReadinessOfNodePool(s.InstanceTypes, nodePool)).To(Equal(instancetype.Current))
			_, pending = instancetype.Awaiting(s.InstanceTypes, []*v1.NodePool{nodePool})
			Expect(pending).To(BeFalse())
			Eventually(wakes.Load).Should(BeNumerically(">", before), "the evaluation wakes a pass waiting on it")
		})
		It("should read a republished NodeClass's overlays as unevaluated until they're evaluated against its new instance types", func() {
			evaluate(s, ref)
			Expect(instancetype.ReadinessOfNodePool(s.InstanceTypes, nodePool)).To(Equal(instancetype.Current))
			evaluated := karpentercluster.Shape(s, ref)

			// A new generation whose instance types are the same shape leaves the overlays evaluated.
			generation := nodeClass.Generation
			stored := nodeClass.DeepCopy()
			nodeClass.Spec.Tags = map[string]string{"republish": test.RandomName()}
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
			Eventually(func(g Gomega) {
				nc, _ := nodeclass.Get(s.NodeClasses, ref)
				g.Expect(nc.Object.GetGeneration()).To(BeNumerically(">", generation))
			}).Should(Succeed())
			Expect(instancetype.ReadinessOfNodePool(s.InstanceTypes, nodePool)).To(Equal(instancetype.Pending), "the new generation isn't resolved")
			Expect(lo.Must(feedOf(s).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})).Requeue).To(BeFalse()) //nolint:staticcheck // publishes once
			Expect(karpentercluster.Shape(s, ref)).To(Equal(evaluated))
			Expect(instancetype.ReadinessOfNodePool(s.InstanceTypes, nodePool)).To(Equal(instancetype.Current))

			// Instance types of a new shape, at the same generation, read as unevaluated until they're evaluated.
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
			Expect(karpentercluster.Shape(s, ref)).ToNot(Equal(evaluated))
			_, readiness := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(readiness).To(Equal(instancetype.Pending), "the overlays were evaluated against the instance types the change replaced")

			evaluate(s, ref)
			_, readiness = instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(readiness).To(Equal(instancetype.Current))
		})
		It("should apply the highest weight adjustments whose condition the NodePool meets", func() {
			it := cloudProvider.InstanceTypeList()[0]
			offering := it.Offerings[0]
			other := scheduling.NewRequirements(scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, "other"))
			mine := scheduling.NewRequirements(scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, nodePool.Name))
			s.Adjustments.Publish(
				map[instancetype.Key]instancetype.CapacityOverlays{key(): {
					{Overlay: "other", Weight: 30, Condition: other, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("9")}},
					{Overlay: "high", Weight: 20, Condition: mine, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
					{Overlay: "low", Weight: 10, Condition: mine, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				}},
				map[instancetype.OfferingKey]instancetype.PriceOverlays{instancetype.OfferingKeyOf(key(), offering): {
					{Overlay: "other", Weight: 30, Condition: other, Price: "100"},
					{Overlay: "mine", Weight: 20, Condition: mine, Price: "+1"},
				}}, map[v1.NodeClassReference]int64{ref: karpentercluster.Shape(s, ref)})
			Eventually(func(g Gomega) {
				its, readiness := instancetype.NodePool(s.InstanceTypes, nodePool)
				g.Expect(readiness).To(Equal(instancetype.Current))
				g.Expect(its[0].Capacity.Cpu().String()).To(Equal("4"))
				g.Expect(its[0].Capacity.Memory().String()).To(Equal("1Gi"))
				g.Expect(its[0].Offerings[0].Price).To(BeNumerically("~", offering.Price+1, 0.0001))
			}).Should(Succeed())
			Expect(it.Capacity.Cpu().String()).To(Equal("2"), "the provider's instance type is unchanged")
			Expect(offering.Price).ToNot(BeNumerically("~", 101, 0.0001))
			// Another NodePool meets neither condition and reads the provider's own.
			np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "unadjusted"}})
			its, readiness := instancetype.NodePool(s.InstanceTypes, np)
			Expect(readiness).To(Equal(instancetype.Current))
			Expect(its[0]).To(BeIdenticalTo(it))

			// Dropping the adjustments leaves the provider's own.
			evaluate(s, ref)
			Eventually(func(g Gomega) {
				its, _ := instancetype.NodePool(s.InstanceTypes, nodePool)
				g.Expect(its[0]).To(BeIdenticalTo(it))
			}).Should(Succeed())
		})
	})
})

// offeringsOf returns the offerings of the instance type key names that s holds, by key.
func offeringsOf(s karpentercluster.State, key instancetype.Key) map[instancetype.OfferingKey]instancetype.OfferingEntry {
	offerings := map[instancetype.OfferingKey]instancetype.OfferingEntry{}
	for k, e := range s.InstanceTypes.Offerings.List() {
		if k.InstanceTypeKey() == key && e.Object.Offering != nil {
			offerings[k] = e
		}
	}
	return offerings
}

// evaluate records the NodeClass's NodeOverlays as evaluated against the instance types s holds, with no adjustments,
// as the NodeOverlay evaluation does.
func evaluate(s karpentercluster.State, ref v1.NodeClassReference) {
	s.Adjustments.Publish(nil, nil, map[v1.NodeClassReference]int64{ref: karpentercluster.Shape(s, ref)})
}

// feedOf is the NodeClass controller of s, which hands the suite's provider's offering source each NodeClass.
func feedOf(s karpentercluster.State) *instancetype.Controller {
	return karpentercluster.Feed(s, cloudProvider)
}

// changingProvider is the suite's provider, whose offering source calls change, if it's set, each time it resolves a
// NodeClass, before it resolves the provider's instance types for it, as a NodeClass that changes while the provider
// computes them.
type changingProvider struct {
	*fake.CloudProvider
	change    atomic.Pointer[func()]
	offerings *offering.Source
}

func newChangingProvider(change func()) *changingProvider {
	p := &changingProvider{CloudProvider: cloudProvider}
	p.change.Store(&change)
	p.offerings = offering.NewSource(func(_ context.Context, nodeClass client.Object) (cloudprovider.InstanceTypes, int64, error) {
		if change := p.change.Load(); change != nil {
			(*change)()
		}
		return p.InstanceTypesForNodeClass(nodeClass.GetName()), nodeClass.GetGeneration(), nil
	})
	return p
}

func (p *changingProvider) Offerings() cloudprovider.OfferingSource { return p.offerings }
