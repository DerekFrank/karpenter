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

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = ginkgo.Describe("Contributions", func() {
	ginkgo.It("should keep the contribution laws for NodeClaim contributions", func() {
		// The values set their fields, so their laws hold from the zero field.
		statetest.ExpectContribution(ginkgo.GinkgoT(), Deleting(false), Deleting(false), Deleting(true))
		statetest.ExpectContribution(ginkgo.GinkgoT(), BufferPodCount(0), BufferPodCount(1), BufferPodCount(3))
		for _, b := range []Nominations{0, 2} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, Nominations(1), Nominations(0))
		}
		// A LinkedNode holds a persistent map, which equality.Semantic can't walk, so it compares as the store does.
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), LinkedNode.Equal, LinkedNode{}, linkedNode{v: LinkedNode{Node: test.Node()}}, linkedNode{v: LinkedNode{Node: test.Node()}})
	})
})
