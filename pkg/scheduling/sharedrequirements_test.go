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

package scheduling

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

var _ = Describe("SharedRequirements", func() {
	// A complete node's requirements are its labels, each In its one value: IsCompatible of a selector's requirements,
	// without options, agrees with the selector, so a missing key is an absent label, well known or not.
	DescribeTable("should match a complete node's labels as a label selector does",
		func(selector metav1.LabelSelector) {
			nodeLabels := map[string]string{"team": "a", corev1.LabelTopologyZone: "z1"}
			s, err := metav1.LabelSelectorAsSelector(&selector)
			Expect(err).ToNot(HaveOccurred())
			requirements := NewRequirements()
			for key, value := range selector.MatchLabels {
				requirements.Add(NewRequirement(key, corev1.NodeSelectorOpIn, value))
			}
			for _, e := range selector.MatchExpressions {
				requirements.Add(NewRequirement(e.Key, corev1.NodeSelectorOperator(e.Operator), e.Values...))
			}
			shared := Share(NewLabelRequirements(nodeLabels))
			Expect(shared.IsCompatible(requirements)).To(Equal(s.Matches(labelSet(nodeLabels))), "IsCompatible of %v, against the selector %s", requirements, s)
		},
		Entry("In, matching", expression("team", metav1.LabelSelectorOpIn, "a", "b")),
		Entry("In, not matching", expression("team", metav1.LabelSelectorOpIn, "b")),
		Entry("In, missing custom key", expression("tier", metav1.LabelSelectorOpIn, "gold")),
		Entry("In, missing well known key", expression(corev1.LabelInstanceTypeStable, metav1.LabelSelectorOpIn, "m5.large")),
		Entry("In, present well known key", expression(corev1.LabelTopologyZone, metav1.LabelSelectorOpIn, "z1")),
		Entry("NotIn, its value", expression("team", metav1.LabelSelectorOpNotIn, "a")),
		Entry("NotIn, another value", expression("team", metav1.LabelSelectorOpNotIn, "b")),
		Entry("NotIn, missing custom key", expression("tier", metav1.LabelSelectorOpNotIn, "gold")),
		Entry("NotIn, missing well known key", expression(corev1.LabelInstanceTypeStable, metav1.LabelSelectorOpNotIn, "m5.large")),
		Entry("Exists, present", expression("team", metav1.LabelSelectorOpExists)),
		Entry("Exists, missing custom key", expression("tier", metav1.LabelSelectorOpExists)),
		Entry("Exists, missing well known key", expression(corev1.LabelInstanceTypeStable, metav1.LabelSelectorOpExists)),
		Entry("DoesNotExist, present", expression("team", metav1.LabelSelectorOpDoesNotExist)),
		Entry("DoesNotExist, missing custom key", expression("tier", metav1.LabelSelectorOpDoesNotExist)),
		Entry("DoesNotExist, missing well known key", expression(corev1.LabelInstanceTypeStable, metav1.LabelSelectorOpDoesNotExist)),
		Entry("MatchLabels, matching", metav1.LabelSelector{MatchLabels: map[string]string{"team": "a", corev1.LabelTopologyZone: "z1"}}),
		Entry("MatchLabels, not matching", metav1.LabelSelector{MatchLabels: map[string]string{"team": "a", corev1.LabelTopologyZone: "z2"}}),
		Entry("In and NotIn on one key", metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "team", Operator: metav1.LabelSelectorOpIn, Values: []string{"a", "b"}},
			{Key: "team", Operator: metav1.LabelSelectorOpNotIn, Values: []string{"a"}},
		}}),
		Entry("the empty selector", metav1.LabelSelector{}),
	)
	It("should clone requirements a change to which leaves the shared ones as they were", func() {
		shared := Share(NewLabelRequirements(map[string]string{"team": "a"}))
		clone := shared.Clone()
		clone.Get("team").Insert("b")
		clone.Add(NewRequirement("tier", corev1.NodeSelectorOpIn, "gold"))
		Expect(shared.Equal(Share(NewLabelRequirements(map[string]string{"team": "a"})))).To(BeTrue())
		Expect(shared.Same(shared)).To(BeTrue())
		Expect(shared.Same(Share(clone))).To(BeFalse())
	})
})

func expression(key string, op metav1.LabelSelectorOperator, values ...string) metav1.LabelSelector {
	return metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: key, Operator: op, Values: values}}}
}

func labelSet(m map[string]string) labels.Set { return labels.Set(m) }
