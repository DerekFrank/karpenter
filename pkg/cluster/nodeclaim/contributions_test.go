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
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// capacity is a capacity of q CPU.
func capacity(q string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}
}

var _ = ginkgo.Describe("Contributions", func() {
	ginkgo.It("should keep the contribution laws for NodeClaim contributions", func() {
		// The values set their fields, so their laws hold from the zero field.
		statetest.ExpectContribution(ginkgo.GinkgoT(), Deleting(false), Deleting(false), Deleting(true))
		statetest.ExpectContribution(ginkgo.GinkgoT(), BufferPodCount(0), BufferPodCount(1), BufferPodCount(3))
		// A LinkedNode holds a persistent map, which equality.Semantic can't walk, so it compares as the store does.
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), LinkedNode.Equal, LinkedNode{}, linkedNode{v: LinkedNode{Node: test.Node()}}, linkedNode{v: LinkedNode{Node: test.Node()}})
		for _, base := range []LimitUsage{{}, LimitUsageOf(capacity("3"))} {
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), LimitUsage.Equal, base, LimitUsageOf(capacity("1")), LimitUsageOf(capacity("2")))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), LimitUsage.Equal, base, LimitUsageOf(nil), LimitUsage{})
		}
		// A NodeClaim's whole usage leaving drops the resources it zeroes, and an empty limit's usage is nil.
		launched := LimitUsageOf(capacity("2"))
		Expect(LimitUsage{}.Update(launched.Update(LimitUsage{}, LimitUsage{}), launched).Resources).To(BeNil())
	})
	ginkgo.It("should count a NodeClaim's usage only once it has a launched capacity", func() {
		nc := test.NodeClaim()
		nc.Status.Capacity = nil
		Expect(NodeClaimLimitUsage(nc)).To(Equal(LimitUsage{}), "an unlaunched NodeClaim counts nothing, not its one node")
		nc.Status.Capacity = corev1.ResourceList{resources.Node: resource.MustParse("1")}
		Expect(NodeClaimLimitUsage(nc)).To(Equal(LimitUsage{}), "a capacity of the node alone reads as unlaunched")
		nc.Status.Capacity = capacity("2")
		Expect(NodeClaimLimitUsage(nc).Equal(LimitUsageOf(capacity("2")))).To(BeTrue(), "a launched NodeClaim's capacity and its one node")
	})
})
