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
	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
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
		Eventually(func() cluster.Derived { return statetest.DerivedOf(s.Cluster.Reader, cluster.TheCluster) }).Should(Equal(cluster.Derived{UnlaunchedNodeClaims: 1, LaunchedNodeClaims: 2, UnmanagedNodes: 1}))

		// A NodeClaim that launches moves its count, and a Node that gains the NodePool label is no longer unmanaged.
		unlaunched.Status.ProviderID = "fake://unlaunched"
		unmanaged.Labels[v1.NodePoolLabelKey] = "a"
		apply(unlaunched, unmanaged)
		Eventually(func() cluster.Derived { return statetest.DerivedOf(s.Cluster.Reader, cluster.TheCluster) }).Should(Equal(cluster.Derived{LaunchedNodeClaims: 3}))

		remove(unlaunched, launched, deleting)
		Eventually(func() cluster.Derived { return statetest.DerivedOf(s.Cluster.Reader, cluster.TheCluster) }).Should(BeZero())
	})
	It("should enforce CapacityQuotas with the CapacityQuota feature gate, and be synced without it", func() {
		gated := newSuiteState(testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
		ungated := newSuiteState(testContext())
		q := capacityQuota("q", team("a"), "8")
		apply(q)
		DeferCleanup(func() { remove(q) })
		Eventually(func() bool { _, ok := gated.CapacityQuotas.Get("q"); return ok }).Should(BeTrue())
		Expect(capacityquota.Quotas(gated.CapacityQuotas.Reader)).To(HaveLen(1))
		Expect(gated.CapacityQuotas.Synced()).To(BeTrue())
		Expect(ungated.Cluster.Synced()).To(BeTrue())
		Expect(ungated.CapacityQuotas.Synced()).To(BeTrue())
	})
})
