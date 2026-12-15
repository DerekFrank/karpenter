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
	"time"

	"github.com/awslabs/operatorpkg/state/statetest"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/lifecycle"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Launch permits", func() {
	var s karpentercluster.State
	var launches *karpentercluster.LaunchPermits
	var quotaCtx context.Context
	instanceTypes := func() []*cloudprovider.InstanceType {
		return []*cloudprovider.InstanceType{
			fake.NewInstanceType("small", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")})),
			fake.NewInstanceType("large", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("4Gi")})),
		}
	}
	// restart builds cluster state over the objects the API server holds, as a replica that starts does, hydrates it,
	// and returns it with its launch permits, whose pass the gate ran.
	restart := func() (karpentercluster.State, *karpentercluster.LaunchPermits) {
		GinkgoHelper()
		r := karpentercluster.New(quotaCtx, env.Clock, env.Overlay, cloudProvider)
		DeferCleanup(r.Close)
		l := LaunchPermits(r)
		Expect(r.PVCDriverFeed(env.Overlay).Hydrate(ctx)).To(Succeed())
		Expect(PublishInstanceTypes(ctx, r, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Eventually(func() bool { return karpentercluster.Hydrated(r) }).Should(BeTrue())
		return r, l
	}
	usage := func(s karpentercluster.State) corev1.ResourceList {
		return statetest.DerivedOf(s.NodePools.Reader, nodePool.Name).Usage.Resources
	}
	used := func(s karpentercluster.State) corev1.ResourceList {
		return statetest.DerivedOf(s.CapacityQuotas.Reader, "all").Used.Resources
	}
	cpuMemory := func(l corev1.ResourceList) []string {
		return []string{l.Cpu().String(), l.Memory().String(), l.Name(resources.Node, resource.DecimalSI).String()}
	}
	// nodeClaim is a NodeClaim of the suite's NodePool that names instanceTypes, launching since now, as its Launched
	// condition says, or launched with capacity.
	nodeClaim := func(capacity corev1.ResourceList, instanceTypes ...string) *v1.NodeClaim {
		nc := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}},
			Spec: v1.NodeClaimSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: instanceTypes},
			}},
		})
		nc.Status = v1.NodeClaimStatus{Conditions: []status.Condition{{Type: v1.ConditionTypeLaunched, Status: metav1.ConditionUnknown,
			Reason: "Launching", Message: "launching", LastTransitionTime: metav1.NewTime(env.Clock.Now())}}}
		if capacity != nil {
			nc.Status.ProviderID = test.RandomProviderID()
			nc.Status.Capacity = capacity
			nc.Status.Conditions[0].Status = metav1.ConditionTrue
		}
		return nc
	}
	// request requests the limit permits of nc as the provisioner does before it creates it.
	request := func(l *karpentercluster.LaunchPermits, nc *v1.NodeClaim) (corev1.ResourceList, []scheduling.Requirements) {
		GinkgoHelper()
		value := nodeclaim.MaxCapacity(instanceTypes())
		requirements := capacityquota.LaunchRequirements(scheduling.NewNodeSelectorRequirementsWithMinValues(nc.Spec.Requirements...), instanceTypes())
		Expect(l.Usage.RequestPermit(nc.Name, nodePool.Name, corev1.ResourceList(nodePool.Spec.Limits), value, nil)).ToNot(BeNil())
		_, refused := l.Quotas.RequestPermit(nc.Name, requirements, value, nil)
		Expect(refused).To(BeNil())
		return value, requirements
	}
	BeforeEach(func() {
		// Every LastTransitionTime the API server round-trips is in whole seconds.
		quotaCtx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
		env.Clock.SetTime(time.Now().Truncate(time.Second))
		cloudProvider.SetInstanceTypes(instanceTypes())
		s = NewClusterState(quotaCtx, env, cloudProvider)
		launches = LaunchPermits(s)
		nodePool.Spec.Limits = v1.Limits{corev1.ResourceCPU: resource.MustParse("1000")}
		ExpectApplied(ctx, env.Client, nodePool, &autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: "all"}, Spec: autoscalingv1beta1.CapacityQuotaSpec{
			Limits: autoscalingv1beta1.CapacityQuotaLimits{Resources: autoscalingv1beta1.ResourceList{autoscalingv1beta1.ResourceCPU: resource.MustParse("1000")}},
		}})
		Eventually(func() bool { e, ok := s.NodePools.Get(nodePool.Name); return ok && len(e.Object.Spec.Limits) > 0 }).Should(BeTrue())
		Eventually(s.CapacityQuotas.Synced).Should(BeTrue())
		Eventually(func() int { return len(capacityquota.Quotas(s.CapacityQuotas.Reader)) }).Should(Equal(1))
	})

	It("should count, after a restart, the NodeClaims that haven't launched against limits as before it, over the limits or not, until their launch times out", func() {
		inFlight := nodeClaim(nil, "small", "large")
		request(launches, inFlight)
		launched := nodeClaim(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")}, "small")
		ExpectApplied(ctx, env.Client, inFlight, launched)
		Eventually(func() []string { return cpuMemory(usage(s)) }).Should(Equal([]string{"10", "32Gi", "2"}))
		Eventually(func() []string { return cpuMemory(used(s)) }).Should(Equal([]string{"10", "32Gi", "2"}))

		// The NodePool's limits shrink below what counts, so a permit admitted against them is refused.
		nodePool.Spec.Limits = v1.Limits{corev1.ResourceCPU: resource.MustParse("4")}
		ExpectApplied(ctx, env.Client, nodePool)
		r, _ := restart()
		Expect(cpuMemory(usage(r))).To(Equal([]string{"10", "32Gi", "2"}), "counted the NodeClaim in flight as before the restart")
		Expect(cpuMemory(used(r))).To(Equal([]string{"10", "32Gi", "2"}))
		Expect(karpentercluster.Usage(r).RequestPermit("next", nodePool.Name, corev1.ResourceList(nodePool.Spec.Limits), nodeclaim.MaxCapacity(instanceTypes()), nil)).To(BeNil())

		// The permit lasts until the NodeClaim liveness controller gives up on the launch, LaunchTimeout from its
		// Launched condition's last transition.
		env.Clock.Step(lifecycle.LaunchTimeout - time.Nanosecond)
		Expect(cpuMemory(usage(r))).To(Equal([]string{"10", "32Gi", "2"}), "ended the permit before the launch times out")
		Expect(cpuMemory(used(r))).To(Equal([]string{"10", "32Gi", "2"}))
		env.Clock.Step(time.Nanosecond)
		Expect(cpuMemory(usage(r))).To(Equal([]string{"2", "16Gi", "1"}))
		Expect(cpuMemory(used(r))).To(Equal([]string{"2", "16Gi", "1"}))
	})
	It("should hold no permit, after a restart, for a NodeClaim that has launched or is deleting", func() {
		deleting := nodeClaim(nil, "large")
		deleting.Finalizers = []string{v1.TerminationFinalizer}
		launched := nodeClaim(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")}, "small")
		ExpectApplied(ctx, env.Client, deleting, launched)
		Expect(env.Client.Delete(ctx, deleting)).To(Succeed())
		DeferCleanup(func() { ExpectFinalizersRemoved(ctx, env.Client, deleting) })
		Eventually(func() bool {
			e, ok := s.NodeClaims.Get(deleting.Name)
			return ok && !e.Object.DeletionTimestamp.IsZero()
		}).Should(BeTrue())

		r, _ := restart()
		Expect(cpuMemory(usage(r))).To(Equal([]string{"2", "16Gi", "1"}), "held a permit for a NodeClaim that launched or is deleting")
		Expect(cpuMemory(used(r))).To(Equal([]string{"2", "16Gi", "1"}))
		Expect(cpuMemory(statetest.DerivedOf(r.NodePools.Reader, nodePool.Name).Resources.Resources)).To(Equal([]string{"2", "16Gi", "1"}))
	})
	It("should hold a created NodeClaim's permits until its launch times out, from its launch's start rather than its request", func() {
		inFlight := nodeClaim(nil, "small", "large")
		value, requirements := request(launches, inFlight)
		// The NodeClaim is created a moment after its permits are requested, and its launch times out from then.
		env.Clock.Step(3 * time.Second)
		inFlight.Status.Conditions[0].LastTransitionTime = metav1.NewTime(env.Clock.Now())
		ExpectApplied(ctx, env.Client, inFlight)
		Eventually(func() bool { _, ok := s.NodeClaims.Get(inFlight.Name); return ok }).Should(BeTrue())
		launches.Hold(inFlight, value, requirements)

		env.Clock.Step(lifecycle.LaunchTimeout - time.Nanosecond)
		Expect(cpuMemory(usage(s))).To(Equal([]string{"8", "16Gi", "1"}), "ended the permit at its request's deadline, before the launch times out")
		Expect(cpuMemory(used(s))).To(Equal([]string{"8", "16Gi", "1"}))
		env.Clock.Step(time.Nanosecond)
		Expect(cpuMemory(usage(s))).To(Equal([]string{"0", "0", "0"}))
		Expect(cpuMemory(used(s))).To(Equal([]string{"0", "0", "0"}))
	})
})
