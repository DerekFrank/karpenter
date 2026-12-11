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

package capacityquota

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/awslabs/operatorpkg/state/statetest"
)

func TestCapacityQuota(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "CapacityQuota")
}

// nodeResources is a capacity of q CPU.
func nodeResources(q string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}
}

var _ = ginkgo.Describe("Contributions", func() {
	ginkgo.It("should count a NodeClaim's launched capacity once its usage holds more than its one node", func() {
		held := quotaUsage(nodeResources("8"))
		Expect(quotaUsage(nil).Covers(held)).To(BeFalse(), "an unlaunched NodeClaim's one node")
		Expect(quotaUsage(nodeResources("2")).Covers(held)).To(BeTrue(), "a launched NodeClaim's capacity")
		Expect(Usage{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}.Covers(held)).To(BeTrue(), "capacity without the node")
		Expect(Usage{}.Covers(held)).To(BeTrue(), "a deleting NodeClaim's usage, which never will count")
	})
	ginkgo.It("should keep the contribution laws", func() {
		for _, base := range []Usage{{}, quotaUsage(nodeResources("3"))} {
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), Usage.Equal, base, quotaUsage(nodeResources("1")), quotaUsage(nodeResources("2")))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), Usage.Equal, base, quotaUsage(nil), Usage{})
		}
	})
})
