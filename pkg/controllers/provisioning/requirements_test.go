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

package provisioning_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/lifecycle"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("NodeClaim requirements", func() {
	// What an in-flight NodeClaim's labels may be is what its spec.requirements allow: the provisioner folds its
	// NodePool's template labels into them, and resolves each custom label it writes from them.
	It("should allow every label the provisioner writes on a NodeClaim, and those its launch writes", func() {
		nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{
			ObjectMeta: v1.ObjectMeta{Labels: map[string]string{"team": "a"}},
			Spec: v1.NodeClaimTemplateSpec{Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: "tier", Operator: corev1.NodeSelectorOpIn, Values: []string{"gold", "silver"}},
			}},
		}}})
		ExpectApplied(ctx, env.Client, nodePool)
		results := ExpectProvisionedResults(ctx, env.Client, prov, test.UnschedulablePod())
		Expect(results.NewNodeClaims).To(HaveLen(1))
		names, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
		Expect(err).ToNot(HaveOccurred())
		nodeClaim := &v1.NodeClaim{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: names[0]}, nodeClaim)).To(Succeed())

		requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
		for key, value := range nodeClaim.Labels {
			Expect(requirements.Has(key)).To(BeTrue(), "created: label %s=%s isn't in the requirements %s", key, value, requirements)
			Expect(requirements.Get(key).Has(value)).To(BeTrue(), "created: label %s=%s isn't allowed by %s", key, value, requirements.Get(key))
		}
		// A custom label resolved from a requirement takes one of its values; the requirement keeps them all.
		Expect(nodeClaim.Labels).To(HaveKeyWithValue("team", "a"))
		Expect(nodeClaim.Labels).To(HaveKey("tier"))
		Expect(requirements.Get("tier").Values()).To(ConsistOf("gold", "silver"))

		// Launch writes the cloud provider's labels, such as the zone it chose, onto the NodeClaim, and leaves its
		// requirements as they were: each label is one its requirements allow, and the labels pin a value the
		// requirements leave open.
		retrieved, err := cloudProvider.Create(ctx, nodeClaim.DeepCopy())
		Expect(err).ToNot(HaveOccurred())
		launched := lifecycle.PopulateNodeClaimDetails(nodeClaim.DeepCopy(), retrieved)
		Expect(launched.Spec.Requirements).To(Equal(nodeClaim.Spec.Requirements))
		for key, value := range launched.Labels {
			if requirements.Has(key) {
				Expect(requirements.Get(key).Has(value)).To(BeTrue(), "launched: label %s=%s isn't allowed by %s", key, value, requirements.Get(key))
			} else {
				Expect(v1.WellKnownLabels.Has(key)).To(BeTrue(), "launched: label %s=%s is neither in the requirements nor well known", key, value)
			}
		}
		Expect(launched.Labels).To(HaveKey(corev1.LabelTopologyZone))
		Expect(requirements.Get(corev1.LabelTopologyZone).Len()).To(BeNumerically(">", 1), "the requirements leave the zone open")
	})
})
