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

package nodeclaim

import (
	"context"
	"strconv"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	cpfake "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

var _ = ginkgo.Describe("NodeClaim instance types", func() {
	var (
		s      harness
		srcs   *statetest.Objects
		ref    v1.NodeClassReference
		rv     int
		writes int
	)
	put := func(obj client.Object) {
		rv++
		obj.SetResourceVersion(strconv.Itoa(rv))
		srcs.Put(obj)
	}
	// publish publishes instance types a and b with cpu, each with one on-demand offering in zone-a at price.
	publish := func(cpu string, price float64) {
		ginkgo.GinkgoHelper()
		offering := cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{corev1.LabelTopologyZone: "zone-a", v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand}),
			Price:        price, Available: true, Compatible: true,
		}
		var its cloudprovider.InstanceTypes
		for _, name := range []string{"a", "b"} {
			its = append(its, cpfake.NewInstanceType(name, cpfake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}),
				cpfake.WithOfferings(offering)))
		}
		e, _ := nodeclass.Get(s.NodeClasses, ref)
		Expect(s.InstanceTypePublisher.Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: its, ObservedGeneration: 1})).To(Succeed())
	}
	cpuOf := func(l corev1.ResourceList) string {
		q := l[corev1.ResourceCPU]
		return q.String()
	}
	entry := func(name string) Entry {
		ginkgo.GinkgoHelper()
		e, ok := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		Expect(ok).To(BeTrue())
		return e
	}
	ginkgo.BeforeEach(func() {
		ctx, cancel := context.WithCancel(options.ToContext(context.Background(), test.Options()))
		ginkgo.DeferCleanup(cancel)
		st, ss := newHarness(ctx, cpfake.NewCloudProvider())
		s, srcs, rv, writes = st, ss, 0, 0
		s.start(ctx, ss)
		ref = *test.NodeClaim().Spec.NodeClassRef
		put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
		Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, ref); return ok }).Should(BeTrue())
		seen := map[string]bool{}
		for name := range s.NodeClaims.List(client.UnsafeDisableDeepCopy) {
			seen[name] = true
		}
		ginkgo.DeferCleanup(statetest.Notified(s.NodeClaims.Source(nil), func(r reconcile.Request) {
			_, exists := s.NodeClaims.Get(r.Name, client.UnsafeDisableDeepCopy)
			if seen[r.Name] && exists {
				writes++
			}
			seen[r.Name] = exists
		}))
	})
	ginkgo.It("should write no in-flight NodeClaim on a republish that moves only prices, and recount it on one that moves a capacity", func() {
		publish("2", 1)
		nc := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "in-flight", UID: "in-flight"},
			Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b", "c"}},
			}}}
		put(nc)
		Expect(entry("in-flight").Derived.InstanceTypes.Len()).To(Equal(2), "the instance types it names that are published")
		Expect(LaunchCapacity(entry("in-flight"))).To(BeNil(), "c isn't published")
		nc = nc.DeepCopy()
		nc.Spec.Requirements[0].Values = []string{"a", "b"}
		put(nc)
		Expect(cpuOf(LaunchCapacity(entry("in-flight")))).To(Equal("2"), "every launch option it names is published")

		writes = 0
		publish("2", 3)
		Expect(writes).To(Equal(0), "a republish of new prices, and the capacities unchanged")
		publish("4", 3)
		Expect(writes).To(BeNumerically(">", 0))
		Expect(cpuOf(LaunchCapacity(entry("in-flight")))).To(Equal("4"))
	})
	ginkgo.It("should compute an in-flight NodeClaim's launch capacity on a change of what it reads, and not on a status patch", func() {
		publish("2", 1)
		nc := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "in-flight", UID: "in-flight", Labels: map[string]string{"team": "a"}},
			Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"a", "b", "a"}},
			}}}
		put(nc)
		Expect(cpuOf(LaunchCapacity(entry("in-flight")))).To(Equal("2"), "every launch option it names is published, a once")
		inputs := launchInputsOf("in-flight", entry("in-flight"))

		nc = nc.DeepCopy()
		nc.StatusConditions().SetTrueWithReason(v1.ConditionTypeLaunched, "Heartbeat", "")
		put(nc)
		Expect(launchInputsOf("in-flight", entry("in-flight")).Equal(inputs)).To(BeTrue(), "a status patch moves nothing the capacity reads")

		for _, change := range []func(*v1.NodeClaim){
			func(nc *v1.NodeClaim) { nc.Labels["team"] = "b" },
			func(nc *v1.NodeClaim) { nc.Spec.Requirements[0].Values = []string{"a"} },
			func(nc *v1.NodeClaim) {
				nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
			},
		} {
			changed := nc.DeepCopy()
			change(changed)
			e := entry("in-flight")
			e.Object = changed
			Expect(launchInputsOf("in-flight", e).Equal(inputs)).To(BeFalse())
		}
		fewer := launchInputsOf("in-flight", entry("in-flight"))
		fewer.instanceTypes = fewer.instanceTypes.Delete(instancetype.Key{NodeClass: ref, Name: "a"})
		Expect(fewer.Equal(inputs)).To(BeFalse(), "a launch option it holds")
	})
	ginkgo.It("should price a launched NodeClaim from its own entry once its NodeClass is evaluated, and reprice it on its offering's price", func() {
		nc := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "launched", UID: "launched", Labels: map[string]string{
			corev1.LabelInstanceTypeStable: "a", corev1.LabelTopologyZone: "zone-a", v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand,
			v1.NodePoolLabelKey: "default"}},
			Spec:   v1.NodeClaimSpec{NodeClassRef: &ref},
			Status: v1.NodeClaimStatus{ProviderID: "fake://launched", Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}}
		put(nc)
		Expect(entry("launched").Derived.Cost).To(BeZero(), "nothing's published")
		publish("2", 1)
		Expect(entry("launched").Derived.NodeClassEvaluated).To(BeTrue())
		Expect(entry("launched").Derived.PricedInstanceType.InstanceType).ToNot(BeNil(), "a, published")
		Expect(entry("launched").Derived.Cost).To(Equal(1.0))
		publish("2", 3)
		Expect(entry("launched").Derived.Cost).To(Equal(3.0))
	})
})
