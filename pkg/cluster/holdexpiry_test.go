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
	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Hold expiry", func() {
	limits := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}
	held := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")}
	BeforeEach(func() {
		holds.HoldsExpiredTotal.Reset()
	})

	heldNodes := func() int {
		f := statetest.DerivedOf(cs.NodePools.Reader, nodePool.Name)
		unheld, _ := cs.NodePools.Get(nodePool.Name, state.WithoutHolds())
		return f.NodeClaims.Active - unheld.Derived.NodeClaims.Active
	}
	It("should expire a node hold whose NodeClaim is never created at its TTL, and count it", func() {
		Expect(cs.Replicas.ReserveReplicas(nodePool.Name, 1, 2)).To(HaveLen(1))
		Expect(heldNodes()).To(Equal(1))

		env.Clock.Step(nodepool.ReservationTTL)
		Eventually(heldNodes).Should(Equal(0), "an expired hold is held without another Reserve")
		ExpectMetricCounterValue(holds.HoldsExpiredTotal, 1, map[string]string{metrics.HoldStore.Name: metrics.NodePoolHoldStore.Name})
	})
	heldResources := func() corev1.ResourceList {
		return nodepool.Held(cs.NodePools.Reader, nodePool.Name)
	}
	It("should expire a resource hold whose NodeClaim is never created at its TTL", func() {
		Expect(karpentercluster.UsageReservations(cs).ReserveResources("never-created", nodePool.Name, limits, held, nil)).ToNot(BeNil())
		env.Clock.Step(nodepool.ReservationTTL)
		Eventually(heldResources).Should(BeEmpty())
		ExpectMetricCounterValue(holds.HoldsExpiredTotal, 1, map[string]string{metrics.HoldStore.Name: metrics.NodePoolHoldStore.Name})
	})
	It("should expire a resource hold whose NodeClaim cluster state sees, but that doesn't launch, at its TTL", func() {
		nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		nodeClaim.Status = v1.NodeClaimStatus{}
		Expect(karpentercluster.UsageReservations(cs).ReserveResources(nodeClaim.Name, nodePool.Name, limits, held, nil)).ToNot(BeNil())
		ExpectApplied(ctx, env.Client, nodeClaim)

		// The NodeClaim hasn't launched, so what's held counts in its place until its TTL.
		env.Clock.Step(nodepool.ReservationTTL - 1)
		Expect(new(heldResources()[corev1.ResourceCPU])).To(BeComparableTo(new(resource.MustParse("8"))))
		_, expired := FindMetricWithLabelValues("karpenter_cluster_state_holds_expired_total", map[string]string{metrics.HoldStore.Name: metrics.NodePoolHoldStore.Name})
		Expect(expired).To(BeFalse(), "counted an expiry")

		env.Clock.Step(1)
		Eventually(heldResources).Should(BeEmpty())
		ExpectMetricCounterValue(holds.HoldsExpiredTotal, 1, map[string]string{metrics.HoldStore.Name: metrics.NodePoolHoldStore.Name})
		Expect(statetest.DerivedOf(cs.NodePools.Reader, nodePool.Name).Usage.Resources).To(HaveKey(resources.Node), "the NodeClaim stopped counting with its hold")
	})
	It("should never expire a resource hold whose NodeClaim launched in its place", func() {
		nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		nodeClaim.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
		Expect(karpentercluster.UsageReservations(cs).ReserveResources(nodeClaim.Name, nodePool.Name, limits, held, nil)).ToNot(BeNil())
		ExpectApplied(ctx, env.Client, nodeClaim)
		Eventually(heldResources).Should(BeEmpty())
		env.Clock.Step(10 * nodepool.ReservationTTL)
		_, expired := FindMetricWithLabelValues("karpenter_cluster_state_holds_expired_total", map[string]string{metrics.HoldStore.Name: metrics.NodePoolHoldStore.Name})
		Expect(expired).To(BeFalse(), "counted an expiry")
	})
})
