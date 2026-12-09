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
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Contributions", func() {
	It("should keep the contribution laws for the node counts", func() {
		for _, b := range []NodeCounts{{}, {Nodes: 3, Unhealthy: 1}} {
			statetest.ExpectContribution(GinkgoT(), b, nodeCount{nodes: 1}, nodeCount{nodes: 1, unhealthy: 1})
		}
	})
	It("should compare a linked Node by its Node entry's fields", func() {
		a, b := badNode("a", "Kernel"), badNode("b", "Other")
		usage := node.Usage{Pods: 1, Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}
		linked := func(n *corev1.Node, u node.Usage) state.Value[nodeclaim.LinkedNode] {
			return state.Value[nodeclaim.LinkedNode]{V: nodeclaim.LinkedNode{Node: n, Usage: u}}
		}
		Expect(linked(a, usage).Equal(linked(a, usage))).To(BeTrue(), "the same Node entry's fields")
		Expect(linked(a, usage).Equal(linked(a, node.Usage{Pods: 1}))).To(BeFalse(), "another usage")
		Expect(linked(a, usage).Equal(linked(b, usage))).To(BeFalse(), "another Node")
	})
})

// badNode is a Node whose BadNode condition is False for reason.
func badNode(name, reason string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
		{Type: "BadNode", Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: metav1.NewTime(time.Unix(10, 0))},
	}}}
}

// testMatcher returns a matcher of one policy: a Node whose BadNode condition is False needs replacing.
func testMatcher() *repair.PolicyMatcher {
	GinkgoHelper()
	cloudProvider := fake.NewCloudProvider()
	cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
		{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, Action: cloudprovider.ReplaceNode},
		{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^Kernel$", Action: cloudprovider.ReplaceNode},
	}
	ctx := options.ToContext(context.Background(), test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
	matcher, err := repair.NewPolicyMatcher(ctx, cloudProvider)
	Expect(err).ToNot(HaveOccurred())
	Expect(matcher).ToNot(BeNil())
	return matcher
}
