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
	It("should publish a NodeClass's instance types and offerings entry by entry, each at its generation, then the generation", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b"), fake.NewInstanceType("a")})
		Expect(publish()).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))

		its, ok := instancetype.NodeClass(cs.InstanceTypes, ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a", "b"}))
		e, ok := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, Name: "a"})
		Expect(ok).To(BeTrue())
		Expect(e.Object.Generation).To(Equal(nodeClass.Generation))
		count := 0
		for k, o := range offeringsOf(cs, instancetype.Key{NodeClass: ref, Name: "a"}) {
			Expect(k.InstanceType).To(Equal("a"))
			Expect(o.Object.Generation).To(Equal(nodeClass.Generation))
			count++
		}
		Expect(count).To(Equal(len(e.Object.Offerings)))
		nc, ok := nodeclass.Get(cs.NodeClasses, ref)
		Expect(ok).To(BeTrue())
		Expect(nodeclass.ProgressOf(nc).Published).To(Equal(nodeClass.Generation))
		Expect(nodeclass.Published(nc)).To(BeTrue())
	})
	It("should not read a recreated NodeClass as published until its new generation is", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		nc, ok := nodeclass.Get(cs.NodeClasses, ref)
		Expect(ok).To(BeTrue())
		Expect(nodeclass.Published(nc)).To(BeTrue())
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
		nc, _ = nodeclass.Get(cs.NodeClasses, ref)
		// The recreated NodeClass starts at the generation its predecessor was published at.
		Expect(nc.Object.GetGeneration()).To(Equal(generation))
		Expect(nodeclass.Published(nc)).To(BeFalse(), "the recreated NodeClass reads its predecessor's published generation")
		Expect(nodeclass.FeedStatusOf(nc, true)).To(Equal(nodeclass.FeedPending))
		Expect(nodeclass.ProgressOf(nc)).To(BeZero())
		_, synced := instancetype.NodeClass(cs.InstanceTypes, ref)
		Expect(synced).To(BeFalse())

		publish()
		nc, _ = nodeclass.Get(cs.NodeClasses, ref)
		Expect(nodeclass.Published(nc)).To(BeTrue())
	})
	It("should keep the published set while the provider hasn't observed the NodeClass's generation", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		cloudProvider.SetObservedGeneration(ref.Name, nodeClass.Generation-1)
		Expect(publish().Requeue).To(BeTrue()) //nolint:staticcheck // the feed requeues with backoff

		its, ok := instancetype.NodeClass(cs.InstanceTypes, ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a"}))
	})
	It("should drop the entries a set no longer has, and publish an empty set", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a"), fake.NewInstanceType("b")})
		publish()
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("b")})
		publish()
		its, _ := instancetype.NodeClass(cs.InstanceTypes, ref)
		Expect(names(its)).To(Equal([]string{"b"}))
		for range offeringsOf(cs, instancetype.Key{NodeClass: ref, Name: "a"}) {
			Fail("an offering of a dropped instance type remains")
		}

		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{})
		publish()
		its, ok := instancetype.NodeClass(cs.InstanceTypes, ref)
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
		before, _ := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, Name: "a"})
		var changes atomic.Int64
		stop := statetest.Notified(state.Wake(nil, cs.InstanceTypes.InstanceTypes.Source(nil), cs.InstanceTypes.Offerings.Source(nil)), func(reconcile.Request) {
			changes.Add(1)
		})
		defer stop()

		// The provider rebuilds the instance type unchanged.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a", fake.WithResources(resources))})
		publish()
		Expect(changes.Load()).To(BeZero())
		after, _ := cs.InstanceTypes.InstanceTypes.Get(instancetype.Key{NodeClass: ref, Name: "a"})
		Expect(after.Object.InstanceType).To(BeIdenticalTo(before.Object.InstanceType), "the stored instance type, and what it caches, stays")
	})
	It("should keep a NodeClass's instance types published once no NodePool references it, and drop them once it's deleted", func() {
		publish()
		Expect(instancetype.Synced(cs.InstanceTypes, ref)).To(BeTrue())
		ExpectDeleted(ctx, env.Client, nodePool)
		Expect(publish()).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}), "a NodeClass no NodePool references is polled")
		Expect(instancetype.Synced(cs.InstanceTypes, ref)).To(BeTrue())
		Expect(instanceTypesOf(cs, ref)).ToNot(BeEmpty())

		ExpectDeleted(ctx, env.Client, nodeClass)
		Expect(publish()).To(Equal(reconcile.Result{}), "a NodeClass that's gone isn't polled")
		Expect(instancetype.Synced(cs.InstanceTypes, ref)).To(BeFalse())
		Expect(instanceTypesOf(cs, ref)).To(BeEmpty())
	})
	It("should keep the published set when the provider fails", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("a")})
		publish()
		cloudProvider.SetErrorForNodeClass(ref.Name, errors.New("unavailable"))
		_, err := feedOf(cs).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).To(HaveOccurred())
		its, ok := instancetype.NodeClass(cs.InstanceTypes, ref)
		Expect(ok).To(BeTrue())
		Expect(names(its)).To(Equal([]string{"a"}))
	})
	It("should fail, rather than leave pending, a NodeClass whose provider panics", func() {
		provider := &changingProvider{CloudProvider: cloudProvider, change: func() { panic("provider bug") }}
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider)
		DeferCleanup(s.Close)
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		_, err := karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).To(HaveOccurred())
		Expect(nodeclass.FeedStatusOf(nodeclass.Get(s.NodeClasses, ref))).To(Equal(nodeclass.FeedFailed))
	})
	It("should requeue rather than publish a generation for a NodeClass that changed during the provider's read", func() {
		provider := &changingProvider{CloudProvider: cloudProvider, change: func() {
			stored := nodeClass.DeepCopy()
			nodeClass.Labels = lo.Assign(nodeClass.Labels, map[string]string{"changed": test.RandomName()})
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		}}
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, provider)
		DeferCleanup(s.Close)
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		result, err := karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		Expect(err).ToNot(HaveOccurred())
		Expect(result.Requeue).To(BeTrue()) //nolint:staticcheck // the conflict requeues
		Expect(instancetype.Synced(s.InstanceTypes, ref)).To(BeFalse())
		// The change woke the feed again; this time the NodeClass holds still.
		provider.change = nil
		Expect(lo.Must(karpentercluster.Feed(s, provider).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}}))).
			To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))
		Expect(instancetype.Synced(s.InstanceTypes, ref)).To(BeTrue())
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
			return instancetype.Key{NodeClass: ref, Name: "a"}
		}
		It("should wait for the NodeClass's overlays to be evaluated with the NodeOverlay feature gate", func() {
			_, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(ok).To(BeFalse())
			s.Adjustments.Publish(nil, nil)
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			its, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(ok).To(BeTrue())
			Expect(its[0]).To(BeIdenticalTo(cloudProvider.InstanceTypeList()[0]), "an instance type no overlay adjusts is the provider's own")
		})
		It("should report a published NodeClass pending, and wake on its evaluation, until its overlays are evaluated", func() {
			nc, _ := nodeclass.Get(s.NodeClasses, ref)
			before := nodeclass.FeedInputs(ref, nc)
			Expect(instancetype.FeedStatus(s.InstanceTypes, nodePool)).To(Equal(nodeclass.FeedPending))
			_, pending := instancetype.Pending(s.InstanceTypes, []*v1.NodePool{nodePool})
			Expect(pending).To(BeTrue())

			s.Adjustments.Publish(nil, nil)
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			Expect(instancetype.FeedStatus(s.InstanceTypes, nodePool)).To(Equal(nodeclass.FeedPublished))
			_, pending = instancetype.Pending(s.InstanceTypes, []*v1.NodePool{nodePool})
			Expect(pending).To(BeFalse())
			nc, _ = nodeclass.Get(s.NodeClasses, ref)
			Expect(nodeclass.FeedInputs(ref, nc).Equal(before)).To(BeFalse(), "the evaluation wakes a pass waiting on it")
		})
		It("should read a republished NodeClass's overlays as unevaluated until they're evaluated at its new generation", func() {
			evaluated := publishedOf(s, ref)
			s.Adjustments.Publish(nil, nil)
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: evaluated})
			_, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(ok).To(BeTrue())

			stored := nodeClass.DeepCopy()
			nodeClass.Spec.Tags = map[string]string{"republish": test.RandomName()}
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
			Eventually(func(g Gomega) {
				nc, _ := nodeclass.Get(s.NodeClasses, ref)
				g.Expect(nc.Object.GetGeneration()).To(BeNumerically(">", evaluated))
			}).Should(Succeed())
			Expect(lo.Must(feedOf(s).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})).Requeue).To(BeFalse()) //nolint:staticcheck // publishes once
			Expect(publishedOf(s, ref)).To(BeNumerically(">", evaluated))
			_, ok = instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(ok).To(BeFalse(), "the overlays were evaluated at the generation the republish replaced")

			s.Adjustments.Publish(nil, nil)
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			_, ok = instancetype.NodePool(s.InstanceTypes, nodePool)
			Expect(ok).To(BeTrue())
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
				}})
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
			Eventually(func(g Gomega) {
				its, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
				g.Expect(ok).To(BeTrue())
				g.Expect(its[0].Capacity.Cpu().String()).To(Equal("4"))
				g.Expect(its[0].Capacity.Memory().String()).To(Equal("1Gi"))
				g.Expect(its[0].Offerings[0].Price).To(BeNumerically("~", offering.Price+1, 0.0001))
			}).Should(Succeed())
			Expect(it.Capacity.Cpu().String()).To(Equal("2"), "the provider's instance type is unchanged")
			Expect(offering.Price).ToNot(BeNumerically("~", 101, 0.0001))
			// Another NodePool meets neither condition and reads the provider's own.
			np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "unadjusted"}})
			its, ok := instancetype.NodePool(s.InstanceTypes, np)
			Expect(ok).To(BeTrue())
			Expect(its[0]).To(BeIdenticalTo(it))

			// Dropping the adjustments leaves the provider's own.
			s.Adjustments.Publish(nil, nil)
			karpentercluster.Evaluations(s).Record(map[v1.NodeClassReference]int64{ref: publishedOf(s, ref)})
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

// instanceTypesOf returns the instance types of the NodeClass ref names that s holds, by key, synced or not.
func instanceTypesOf(s karpentercluster.State, ref v1.NodeClassReference) map[instancetype.Key]instancetype.Entry {
	its := map[instancetype.Key]instancetype.Entry{}
	for k, e := range s.InstanceTypes.InstanceTypes.List() {
		if k.NodeClass == ref && e.Object.InstanceType != nil {
			its[k] = e
		}
	}
	return its
}

// publishedOf returns the NodeClass's published generation, which the NodeOverlay evaluation evaluates the overlays at.
func publishedOf(s karpentercluster.State, ref v1.NodeClassReference) int64 {
	e, _ := nodeclass.Get(s.NodeClasses, ref)
	return nodeclass.ProgressOf(e).Published
}

// feedOf is an instance type feed of s, publishing the suite's provider's instance types.
func feedOf(s karpentercluster.State) *instancetype.Controller {
	return karpentercluster.Feed(s, cloudProvider)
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
