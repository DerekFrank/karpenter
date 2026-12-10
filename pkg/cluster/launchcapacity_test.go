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
	"github.com/awslabs/operatorpkg/state"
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
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Launch Capacity", func() {
	var s karpentercluster.State
	BeforeEach(func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
			fake.NewInstanceType("small", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")})),
			fake.NewInstanceType("large", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("4Gi")})),
			fake.NewInstanceType("unnamed", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64"), corev1.ResourceMemory: resource.MustParse("64Gi")})),
		})
		s = NewClusterState(options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}})), env, cloudProvider)
		ExpectApplied(ctx, env.Client, &autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: "all"}, Spec: autoscalingv1beta1.CapacityQuotaSpec{
			Limits: autoscalingv1beta1.CapacityQuotaLimits{Resources: autoscalingv1beta1.ResourceList{autoscalingv1beta1.ResourceCPU: resource.MustParse("1000")}},
		}})
		Eventually(s.CapacityQuotas.Synced).Should(BeTrue())
	})
	// usage is what counts against the NodePool's limits, and used what counts against the quota's.
	usage := func() corev1.ResourceList { return state.DerivedOf(s.NodePools.Reader, nodePool.Name).Usage.Resources }
	used := func() corev1.ResourceList {
		return corev1.ResourceList(state.DerivedOf(s.CapacityQuotas.Reader, "all").Used)
	}
	cpuMemory := func(l corev1.ResourceList) []string {
		return []string{l.Cpu().String(), l.Memory().String(), l.Name(resources.Node, resource.DecimalSI).String()}
	}
	// inFlight is a NodeClaim of the suite's NodePool that hasn't launched, which could launch as any of instanceTypes.
	inFlight := func(instanceTypes ...string) *v1.NodeClaim {
		nc := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}},
			Spec: v1.NodeClaimSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: instanceTypes},
			}},
		})
		nc.Status.ProviderID = ""
		return nc
	}

	It("should count an in-flight NodeClaim's largest instance type, and cover what's held for it once it does", func() {
		nc := inFlight("small", "large")
		held := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100"), resources.Node: resource.MustParse("1")}
		Expect(karpentercluster.UsageReservations(s).ReserveResources(nc.Name, nodePool.Name, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000")}, held, nil)).ToNot(BeNil())
		hold, refused := karpentercluster.QuotaReservations(s).Reserve(nc.Name, []scheduling.Requirements{scheduling.NewRequirements()}, held, nil)
		Expect(refused).To(BeNil())
		Expect(hold).ToNot(BeNil())
		Expect(cpuMemory(usage())).To(Equal([]string{"100", "0", "1"}))

		ExpectApplied(ctx, env.Client, nc)
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"8", "16Gi", "1"}))
		Eventually(func() []string { return cpuMemory(used()) }).Should(Equal([]string{"8", "16Gi", "1"}))
		statusUsage := state.DerivedOf(s.NodePools.Reader, nodePool.Name).StatusUsage
		Expect(cpuMemory(statusUsage)).To(Equal([]string{"0", "0", "1"}), "published what an in-flight NodeClaim could launch with")
	})
	It("should re-derive an in-flight NodeClaim's capacity when an instance type it could launch as changes", func() {
		ExpectApplied(ctx, env.Client, inFlight("small", "large"))
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"8", "16Gi", "1"}))
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
			fake.NewInstanceType("small", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")})),
			fake.NewInstanceType("large", fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("32"), corev1.ResourceMemory: resource.MustParse("4Gi")})),
		})
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"32", "16Gi", "1"}))
		Eventually(func() []string { return cpuMemory(used()) }).Should(Equal([]string{"32", "16Gi", "1"}))
	})
	It("should count a launched NodeClaim's own capacity", func() {
		nc := inFlight("small", "large")
		ExpectApplied(ctx, env.Client, nc)
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"8", "16Gi", "1"}))
		nc.Status.ProviderID = test.RandomProviderID()
		nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("16Gi")}
		ExpectApplied(ctx, env.Client, nc)
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"2", "16Gi", "1"}))
		Eventually(func() []string { return cpuMemory(used()) }).Should(Equal([]string{"2", "16Gi", "1"}))
	})
	It("should count an in-flight NodeClaim as a node alone while an instance type it could launch as isn't published", func() {
		nc := inFlight("large", "unpublished")
		held := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100"), resources.Node: resource.MustParse("1")}
		Expect(karpentercluster.UsageReservations(s).ReserveResources(nc.Name, nodePool.Name, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000")}, held, nil)).ToNot(BeNil())
		ExpectApplied(ctx, env.Client, nc)
		Consistently(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"100", "0", "1"}), "ended what's held for it")
		cloudProvider.SetInstanceTypes(append(cloudProvider.InstanceTypeList(), fake.NewInstanceType("unpublished",
			fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("1Gi")}))))
		Eventually(func() []string { return cpuMemory(usage()) }).Should(Equal([]string{"16", "4Gi", "1"}))
	})
})
