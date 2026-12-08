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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclass/instancetypes"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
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
	It("should publish a NodeClass's instance types and offerings entry by entry, each at its generation, then the generation", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b"), fake.NewInstanceType("a")})
		Expect(publish()).To(Equal(reconcile.Result{RequeueAfter: instancetypes.Resync}))

		its, ok := cs.InstanceTypes.NodeClass(ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a", "b"}))
		e, ok := cs.InstanceTypes.Get(karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"})
		Expect(ok).To(BeTrue())
		Expect(e.Object.Generation).To(Equal(nodeClass.Generation))
		count := 0
		for k, o := range offeringsOf(cs, karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"}) {
			Expect(k.InstanceType).To(Equal("a"))
			Expect(o.Object.Generation).To(Equal(nodeClass.Generation))
			count++
		}
		Expect(count).To(Equal(len(e.Object.Offerings)))
		nc, ok := cs.NodeClasses.Get(ref)
		Expect(ok).To(BeTrue())
		Expect(karpentercluster.ProgressOf(nc).Published).To(Equal(nodeClass.Generation))
		Expect(karpentercluster.Published(nc)).To(BeTrue())
	})
	It("should not read a recreated NodeClass as published until its new generation is", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		nc, ok := cs.NodeClasses.Get(ref)
		Expect(ok).To(BeTrue())
		Expect(karpentercluster.Published(nc)).To(BeTrue())
		uid, generation := nodeClass.UID, nodeClass.Generation

		ExpectDeleted(ctx, env.Client, nodeClass)
		Eventually(func() bool { _, ok := cs.NodeClasses.Get(ref); return ok }).Should(BeFalse())
		recreated := test.DefaultNodeClass()
		ExpectApplied(ctx, env.Client, recreated)
		Eventually(func() types.UID {
			e, ok := cs.NodeClasses.Get(ref)
			if !ok {
				return ""
			}
			return e.Object.GetUID()
		}).ShouldNot(Or(BeEmpty(), Equal(uid)))
		nc, _ = cs.NodeClasses.Get(ref)
		// The recreated NodeClass starts at the generation its predecessor was published at.
		Expect(nc.Object.GetGeneration()).To(Equal(generation))
		Expect(karpentercluster.Published(nc)).To(BeFalse(), "the recreated NodeClass reads its predecessor's published generation")
		Expect(karpentercluster.FeedStatusOf(nc, true)).To(Equal(karpentercluster.FeedPending))
		Expect(karpentercluster.ProgressOf(nc)).To(BeZero())
		_, synced := cs.InstanceTypes.NodeClass(ref)
		Expect(synced).To(BeFalse())

		publish()
		nc, _ = cs.NodeClasses.Get(ref)
		Expect(karpentercluster.Published(nc)).To(BeTrue())
		Expect(karpentercluster.ProgressOf(nc).UID).To(Equal(nc.Object.GetUID()))
	})
	It("should keep the published set while the provider hasn't observed the NodeClass's generation", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		cloudProvider.SetObservedGeneration(ref.Name, nodeClass.Generation-1)
		Expect(publish().Requeue).To(BeTrue()) //nolint:staticcheck // the feed requeues with backoff

		its, ok := cs.InstanceTypes.NodeClass(ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a"}))
	})
	It("should drop the entries a set no longer has, and publish an empty set", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a"), fake.NewInstanceType("b")})
		publish()
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		publish()
		its, _ := cs.InstanceTypes.NodeClass(ref)
		Expect(names(its)).To(Equal([]string{"b"}))
		for range offeringsOf(cs, karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"}) {
			Fail("an offering of a dropped instance type remains")
		}

		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{})
		publish()
		its, ok := cs.InstanceTypes.NodeClass(ref)
		Expect(ok).To(BeTrue(), "an empty set is published")
		Expect(its).To(BeEmpty())
		for range cs.InstanceTypes.Offerings.List() {
			Fail("an offering remains")
		}
	})
	It("should change nothing and notify no one for a set equal to the one it holds", func() {
		resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(resources))})
		publish()
		before, _ := cs.InstanceTypes.Get(karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"})
		var changes atomic.Int64
		stop := cs.InstanceTypes.Subscribe(func(state.Change[karpentercluster.InstanceTypeKey, karpentercluster.InstanceType, karpentercluster.InstanceTypeDerived, struct{}]) {
			changes.Add(1)
		})
		defer stop()
		stopOfferings := cs.InstanceTypes.Offerings.Subscribe(func(state.Change[karpentercluster.OfferingKey, karpentercluster.Offering, karpentercluster.OfferingDerived, struct{}]) {
			changes.Add(1)
		})
		defer stopOfferings()

		// The provider rebuilds the instance type unchanged.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(resources))})
		publish()
		Expect(changes.Load()).To(BeZero())
		after, _ := cs.InstanceTypes.Get(karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"})
		Expect(after.Object.InstanceType).To(BeIdenticalTo(before.Object.InstanceType), "the stored instance type, and what it caches, stays")
	})
	It("should keep a NodeClass's instance types published once no NodePool references it, and drop them once it's deleted", func() {
		publish()
		Expect(cs.InstanceTypes.Synced(ref)).To(BeTrue())
		ExpectDeleted(ctx, env.Client, nodePool)
		Expect(publish()).To(Equal(reconcile.Result{RequeueAfter: instancetypes.Resync}), "a NodeClass no NodePool references is polled")
		Expect(cs.InstanceTypes.Synced(ref)).To(BeTrue())
		Expect(instanceTypesOf(cs, ref)).ToNot(BeEmpty())

		ExpectDeleted(ctx, env.Client, nodeClass)
		Expect(publish()).To(Equal(reconcile.Result{}), "a NodeClass that's gone isn't polled")
		Expect(cs.InstanceTypes.Synced(ref)).To(BeFalse())
		Expect(instanceTypesOf(cs, ref)).To(BeEmpty())
	})
	It("should keep the published set when the provider fails", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		cloudProvider.SetErrorForNodeClass(ref.Name, errors.New("unavailable"))
		_, err := feedOf(cs).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).To(HaveOccurred())
		its, ok := cs.InstanceTypes.NodeClass(ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a"}))
	})
	It("should requeue rather than publish a generation for a NodeClass that changed during the provider's read", func() {
		provider := &changingProvider{CloudProvider: cloudProvider, change: func() {
			stored := nodeClass.DeepCopy()
			nodeClass.Labels = lo.Assign(nodeClass.Labels, map[string]string{"changed": test.RandomName()})
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		}}
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider, karpentercluster.WithSources(env.Sources))
		DeferCleanup(s.Close)
		Eventually(func() bool { _, ok := s.NodeClasses.Get(ref); return ok }).Should(BeTrue())
		result, err := instancetypes.NewController(provider, s.NodeClasses, s.InstanceTypePublisher).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).ToNot(HaveOccurred())
		Expect(result.Requeue).To(BeTrue()) //nolint:staticcheck // the conflict requeues
		Expect(s.InstanceTypes.Synced(ref)).To(BeFalse())
		// The change woke the feed again; this time the NodeClass holds still.
		provider.change = nil
		Expect(lo.Must(instancetypes.NewController(provider, s.NodeClasses, s.InstanceTypePublisher).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}))).
			To(Equal(reconcile.Result{RequeueAfter: instancetypes.Resync}))
		Expect(s.InstanceTypes.Synced(ref)).To(BeTrue())
	})
	Context("NodePool", func() {
		var s karpentercluster.State
		BeforeEach(func() {
			gated := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
			s = karpentercluster.New(gated, env.Clock, env.Overlay, cloudProvider, karpentercluster.WithSources(env.Sources))
			DeferCleanup(s.Close)
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}))})
			Eventually(func() bool { _, ok := s.NodeClasses.Get(ref); return ok }).Should(BeTrue())
			Expect(lo.Must(feedOf(s).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})).Requeue).To(BeFalse()) //nolint:staticcheck // publishes once
		})
		key := func() karpentercluster.InstanceTypeKey {
			return karpentercluster.InstanceTypeKey{NodeClass: ref, Name: "a"}
		}
		It("should wait for the NodeClass's overlays to be evaluated with the NodeOverlay feature gate", func() {
			_, ok := s.InstanceTypes.NodePool(nodePool)
			Expect(ok).To(BeFalse())
			s.Adjustments.Publish(nil, nil, map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			its, ok := s.InstanceTypes.NodePool(nodePool)
			Expect(ok).To(BeTrue())
			Expect(its[0]).To(BeIdenticalTo(cloudProvider.InstanceTypeList()[0]), "an instance type no overlay adjusts is the provider's own")
		})
		It("should read a republished NodeClass's overlays as unevaluated until they're evaluated at its new generation", func() {
			evaluated := publishedOf(s, ref)
			s.Adjustments.Publish(nil, nil, map[v1.NodeClassReference]int64{ref: evaluated})
			_, ok := s.InstanceTypes.NodePool(nodePool)
			Expect(ok).To(BeTrue())

			stored := nodeClass.DeepCopy()
			nodeClass.Spec.Tags = map[string]string{"republish": test.RandomName()}
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
			Eventually(func(g Gomega) {
				nc, _ := s.NodeClasses.Get(ref)
				g.Expect(nc.Object.GetGeneration()).To(BeNumerically(">", evaluated))
			}).Should(Succeed())
			Expect(lo.Must(feedOf(s).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})).Requeue).To(BeFalse()) //nolint:staticcheck // publishes once
			Expect(publishedOf(s, ref)).To(BeNumerically(">", evaluated))
			_, ok = s.InstanceTypes.NodePool(nodePool)
			Expect(ok).To(BeFalse(), "the overlays were evaluated at the generation the republish replaced")

			s.Adjustments.Publish(nil, nil, map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			_, ok = s.InstanceTypes.NodePool(nodePool)
			Expect(ok).To(BeTrue())
		})
		It("should apply the highest weight adjustments whose condition the NodePool meets", func() {
			it := cloudProvider.InstanceTypeList()[0]
			offering := it.Offerings[0]
			other := scheduling.NewRequirements(scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, "other"))
			mine := scheduling.NewRequirements(scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, nodePool.Name))
			s.Adjustments.Publish(
				map[karpentercluster.InstanceTypeKey]karpentercluster.CapacityOverlays{key(): {
					{Overlay: "other", Weight: 30, Condition: other, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("9")}},
					{Overlay: "high", Weight: 20, Condition: mine, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
					{Overlay: "low", Weight: 10, Condition: mine, Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				}},
				map[karpentercluster.OfferingKey]karpentercluster.PriceOverlays{karpentercluster.OfferingKeyOf(key(), offering): {
					{Overlay: "other", Weight: 30, Condition: other, Price: "100"},
					{Overlay: "mine", Weight: 20, Condition: mine, Price: "+1"},
				}},
				map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			Eventually(func(g Gomega) {
				its, ok := s.InstanceTypes.NodePool(nodePool)
				g.Expect(ok).To(BeTrue())
				g.Expect(its[0].Capacity.Cpu().String()).To(Equal("4"))
				g.Expect(its[0].Capacity.Memory().String()).To(Equal("1Gi"))
				g.Expect(its[0].Offerings[0].Price).To(BeNumerically("~", offering.Price+1, 0.0001))
			}).Should(Succeed())
			Expect(it.Capacity.Cpu().String()).To(Equal("2"), "the provider's instance type is unchanged")
			Expect(offering.Price).ToNot(BeNumerically("~", 101, 0.0001))
			// Another NodePool meets neither condition and reads the provider's own.
			np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "unadjusted"}})
			its, ok := s.InstanceTypes.NodePool(np)
			Expect(ok).To(BeTrue())
			Expect(its[0]).To(BeIdenticalTo(it))

			// Dropping the adjustments leaves the provider's own.
			s.Adjustments.Publish(nil, nil, map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			Eventually(func(g Gomega) {
				its, _ := s.InstanceTypes.NodePool(nodePool)
				g.Expect(its[0]).To(BeIdenticalTo(it))
			}).Should(Succeed())
		})
	})
})

// offeringsOf returns the offerings of the instance type key names that s holds, by key.
func offeringsOf(s karpentercluster.State, key karpentercluster.InstanceTypeKey) map[karpentercluster.OfferingKey]karpentercluster.OfferingEntry {
	offerings := map[karpentercluster.OfferingKey]karpentercluster.OfferingEntry{}
	for k, e := range s.InstanceTypes.Offerings.List() {
		if k.InstanceTypeKey() == key && e.Object.Offering != nil {
			offerings[k] = e
		}
	}
	return offerings
}

// instanceTypesOf returns the instance types of the NodeClass ref names that s holds, by key, synced or not.
func instanceTypesOf(s karpentercluster.State, ref v1.NodeClassReference) map[karpentercluster.InstanceTypeKey]karpentercluster.InstanceTypeEntry {
	its := map[karpentercluster.InstanceTypeKey]karpentercluster.InstanceTypeEntry{}
	for k, e := range s.InstanceTypes.List() {
		if k.NodeClass == ref && e.Object.InstanceType != nil {
			its[k] = e
		}
	}
	return its
}

// publishedOf returns the NodeClass's published generation, which the nodeoverlay controller evaluates the overlays at.
func publishedOf(s karpentercluster.State, ref v1.NodeClassReference) int64 {
	e, _ := s.NodeClasses.Get(ref)
	return karpentercluster.ProgressOf(e).Published
}

// feedOf is an instance type feed of s, publishing the suite's provider's instance types.
func feedOf(s karpentercluster.State) *instancetypes.Controller {
	return instancetypes.NewController(cloudProvider, s.NodeClasses, s.InstanceTypePublisher)
}

// changingProvider calls change, if it's set, each time it reports instance types, as a NodeClass that changes while
// the provider computes them.
type changingProvider struct {
	cloudprovider.CloudProvider
	change func()
}

func (p *changingProvider) InstanceTypes(ctx context.Context, nodeClass client.Object) (cloudprovider.InstanceTypeSet, error) {
	if p.change != nil {
		p.change()
	}
	return p.CloudProvider.InstanceTypes(ctx, nodeClass)
}
