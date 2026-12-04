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

package cluster

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Cluster", func() {
	It("should count the NodeClaims by launch, deleting ones included, and the unmanaged Nodes", func() {
		s := newSuiteState(testContext())
		unlaunched := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "unlaunched"}})
		unlaunched.Status.ProviderID = ""
		launched := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "launched"}, Status: v1.NodeClaimStatus{ProviderID: "fake://launched"}})
		deleting := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "deleting"}, Status: v1.NodeClaimStatus{ProviderID: "fake://deleting"}})
		unmanaged := healthNode("unmanaged", "", false)
		managed := healthNode("managed", "a", false)
		for _, node := range []*corev1.Node{unmanaged, managed} {
			node.UID, node.ResourceVersion = "", ""
		}
		apply(unlaunched, launched, deleting, unmanaged, managed)
		markDeleting(deleting)
		Eventually(func() ClusterDerived { return derivedOf(s.Cluster.Reader, TheCluster) }).Should(Equal(ClusterDerived{UnlaunchedNodeClaims: 1, LaunchedNodeClaims: 2, UnmanagedNodes: 1}))

		// A NodeClaim that launches moves its count, and a Node that gains the NodePool label is no longer unmanaged.
		unlaunched.Status.ProviderID = "fake://unlaunched"
		unmanaged.Labels[v1.NodePoolLabelKey] = "a"
		apply(unlaunched, unmanaged)
		Eventually(func() ClusterDerived { return derivedOf(s.Cluster.Reader, TheCluster) }).Should(Equal(ClusterDerived{LaunchedNodeClaims: 3}))

		remove(unlaunched, launched, deleting)
		Eventually(func() ClusterDerived { return derivedOf(s.Cluster.Reader, TheCluster) }).Should(BeZero())
	})
	It("should count the CapacityQuotas not enforced yet with the CapacityQuota feature gate, and none without it", func() {
		gated := newSuiteState(testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
		ungated := newSuiteState(testContext())
		q := capacityQuota("q", team("a"), "8")
		apply(q)
		DeferCleanup(func() { remove(q) })
		Eventually(func() int { return derivedOf(gated.Cluster.Reader, TheCluster).PendingQuotas }).Should(Equal(1))
		Expect(gated.CapacityQuotas.Synced()).To(BeFalse())
		Expect(derivedOf(ungated.Cluster.Reader, TheCluster).PendingQuotas).To(BeZero())
		Expect(ungated.Cluster.Synced()).To(BeTrue())

		_, err := NewQuotaController(gated.CapacityQuotas).Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: "q"}})
		Expect(err).ToNot(HaveOccurred())
		Eventually(func() int { return derivedOf(gated.Cluster.Reader, TheCluster).PendingQuotas }).Should(BeZero())
		Expect(gated.CapacityQuotas.Synced()).To(BeTrue())
	})
	It("should count node health by the policy DeriveNodeHealth and DeriveLegacyNodeHealth are built with, and panic on a second build", func() {
		s := newSuiteState(testContext())
		nodes := []*corev1.Node{healthNode("a-1", "a", true), healthNode("a-2", "a", false)}
		for _, node := range nodes {
			node.UID, node.ResourceVersion = "", ""
		}
		apply(nodes[0], nodes[1])
		Expect(derivedOf(s.Cluster.Reader, TheCluster).NodeHealth).To(BeZero(), "counted before a controller derives it")
		bad := func(node *corev1.Node) bool { return len(node.Status.Conditions) != 0 }
		s.Cluster.DeriveNodeHealth(s.Nodes, bad)
		s.NodePools.DeriveLegacyNodeHealth(s.Nodes, bad)
		Eventually(func() NodeCounts { return derivedOf(s.Cluster.Reader, TheCluster).NodeHealth }).Should(Equal(NodeCounts{Nodes: 2, Unhealthy: 1}))
		Eventually(func() NodeCounts { return derivedOf(s.NodePools.Reader, "a").LegacyNodeHealth }).Should(Equal(NodeCounts{Nodes: 2, Unhealthy: 1}))

		// A second build of the same field is a double registration.
		every := func(*corev1.Node) bool { return true }
		Expect(func() { s.Cluster.DeriveNodeHealth(s.Nodes, every) }).To(PanicWith(ContainSubstring("ClusterDerived.NodeHealth")))
		Expect(func() { s.NodePools.DeriveLegacyNodeHealth(s.Nodes, every) }).To(PanicWith(ContainSubstring("NodePoolFields.LegacyNodeHealth")))
		Consistently(func() NodeCounts { return derivedOf(s.Cluster.Reader, TheCluster).NodeHealth }).Should(Equal(NodeCounts{Nodes: 2, Unhealthy: 1}))
	})
})
