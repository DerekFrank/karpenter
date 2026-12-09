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
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Unhealthy Nodes", func() {
	badNode := func() corev1.NodeCondition {
		return corev1.NodeCondition{Type: "BadNode", Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(env.Clock.Now())}
	}
	managedNode := func(conditions ...corev1.NodeCondition) (*v1.NodeClaim, *corev1.Node) {
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.NodePoolLabelKey:            nodePool.Name,
			corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
		}}})
		node.Status.Conditions = append(node.Status.Conditions, conditions...)
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		return nodeClaim, node
	}
	updateNode := func(node *corev1.Node, mutate func(*corev1.Node)) {
		node = ExpectExists(ctx, env.Client, node)
		mutate(node)
		ExpectApplied(ctx, env.Client, node)
	}
	heartbeat := func(node *corev1.Node) {
		updateNode(node, func(n *corev1.Node) {
			for i := range n.Status.Conditions {
				n.Status.Conditions[i].LastHeartbeatTime = metav1.NewTime(env.Clock.Now().Add(time.Minute))
			}
		})
	}
	// expectRepair runs check on the repair decision for the node whose Node is node at now, until it passes.
	expectRepair := func(node *corev1.Node, now time.Time, check func(g Gomega, result repair.Result)) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			n, ok := cs.Nodes.Get(node.Name)
			g.Expect(ok).To(BeTrue(), "cluster state holds no Node %s", node.Name)
			e, ok := cs.NodeClaims.Get(clusternode.OwnerNodeClaim(n.Object))
			g.Expect(ok).To(BeTrue(), "cluster state holds no NodeClaim for Node %s", node.Name)
			check(g, repairResult(cs.Nodes, e, now))
		}).Should(Succeed())
	}
	unhealthyNames := func() []string {
		var names []string
		for _, e := range cs.NodeClaims.List() {
			// Past every policy's toleration, so this lists Nodes that match any policy.
			if repairResult(cs.Nodes, e, env.Clock.Now().Add(24*time.Hour)).Action != "" {
				names = append(names, e.Derived.Linked.Node.Name)
			}
		}
		return names
	}

	// linkedNames lists the Nodes the NodeClaims' entries link.
	linkedNames := func() []string {
		var names []string
		for _, e := range cs.NodeClaims.List() {
			if e.Derived.Linked.Node != nil {
				names = append(names, e.Derived.Linked.Node.Name)
			}
		}
		return names
	}

	var matcher *repair.PolicyMatcher
	// useMatcher builds cluster state around a matcher, as the operator does once at startup.
	useMatcher := func(m *repair.PolicyMatcher) {
		cs = NewClusterState(ctx, env, cloudProvider, WithClusterOptions(karpentercluster.WithRepairPolicyMatcher(m)))
	}

	BeforeEach(func() {
		cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, TolerationDuration: 30 * time.Minute, Action: cloudprovider.ReplaceNode},
			{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^Kernel$", TolerationDuration: time.Minute, Action: cloudprovider.ReplaceNode},
			{ConditionType: corev1.NodeReady, ConditionStatus: corev1.ConditionUnknown, ReasonRegex: ".*", TolerationDuration: 10 * time.Minute, Action: cloudprovider.ReplaceNode},
		}
		matcher = lo.Must(repair.NewPolicyMatcher(
			options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}})), cloudProvider))
		useMatcher(matcher)
	})

	It("should mark a node unhealthy as soon as a condition matches a policy, before its toleration elapses", func() {
		_, unhealthy := managedNode(badNode())
		_, healthy := managedNode()

		Eventually(unhealthyNames).Should(ConsistOf(unhealthy.Name))
		Eventually(linkedNames).Should(ConsistOf(unhealthy.Name, healthy.Name))
		Consistently(unhealthyNames).Should(ConsistOf(unhealthy.Name))
		expectRepair(unhealthy, env.Clock.Now(), func(g Gomega, result repair.Result) { g.Expect(result.Action).To(BeEmpty()) })
	})
	It("should match on condition type and status", func() {
		_, unknown := managedNode(corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionUnknown})
		managedNode(corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionFalse})
		managedNode(corev1.NodeCondition{Type: "BadNode", Status: corev1.ConditionTrue})

		Eventually(unhealthyNames).Should(ConsistOf(unknown.Name))
		Eventually(linkedNames).Should(HaveLen(3))
		Consistently(unhealthyNames).Should(ConsistOf(unknown.Name))
	})
	It("should match a condition that is not the last one", func() {
		_, node := managedNode(badNode(), corev1.NodeCondition{Type: "Other", Status: corev1.ConditionTrue})

		Eventually(unhealthyNames).Should(ConsistOf(node.Name))
	})
	It("should resolve the toleration against the clock without a Node update", func() {
		_, node := managedNode(badNode())

		env.Clock.Step(31 * time.Minute)
		expectRepair(node, env.Clock.Now(), func(g Gomega, result repair.Result) {
			g.Expect(result.Action).To(Equal(cloudprovider.ReplaceNode))
			g.Expect(result.Condition).To(Equal(corev1.NodeConditionType("BadNode")))
		})
	})
	It("should re-match the policies when a condition's reason changes", func() {
		_, node := managedNode(badNode())
		Eventually(unhealthyNames).Should(ConsistOf(node.Name))
		env.Clock.Step(2 * time.Minute)
		expectRepair(node, env.Clock.Now(), func(g Gomega, result repair.Result) { g.Expect(result.Action).To(BeEmpty()) })

		updateNode(node, func(n *corev1.Node) {
			n.Status.Conditions = []corev1.NodeCondition{badNode()}
			n.Status.Conditions[0].Reason = "Kernel"
			n.Status.Conditions[0].LastTransitionTime = metav1.NewTime(env.Clock.Now().Add(-2 * time.Minute))
		})
		expectRepair(node, env.Clock.Now(), func(g Gomega, result repair.Result) { g.Expect(result.ReasonRegex).To(Equal("^Kernel$")) })
	})
	It("should mark a node healthy when its condition recovers", func() {
		_, node := managedNode(badNode())
		Eventually(unhealthyNames).Should(ConsistOf(node.Name))

		updateNode(node, func(n *corev1.Node) { n.Status.Conditions = nil })
		Eventually(unhealthyNames).Should(BeEmpty())
	})
	It("should keep a node unhealthy across heartbeats", func() {
		_, node := managedNode(badNode())
		Eventually(unhealthyNames).Should(ConsistOf(node.Name))

		heartbeat(node)
		Consistently(unhealthyNames).Should(ConsistOf(node.Name))
	})
	It("should keep a node unhealthy across a NodeClaim update followed by a heartbeat", func() {
		nodeClaim, node := managedNode(badNode())
		Eventually(unhealthyNames).Should(ConsistOf(node.Name))
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		nodeClaim.Labels["updated"] = "true"
		ExpectApplied(ctx, env.Client, nodeClaim)

		heartbeat(node)
		Consistently(unhealthyNames).Should(ConsistOf(node.Name))
	})
	It("should not report a node whose Node was deleted while its NodeClaim remains", func() {
		_, node := managedNode(badNode())
		Eventually(unhealthyNames).Should(ConsistOf(node.Name))
		ExpectDeleted(ctx, env.Client, node)
		ExpectNodeViewCount("==", 1)

		Eventually(unhealthyNames).Should(BeEmpty())
		for _, e := range cs.NodeClaims.List() {
			Expect(repairResult(cs.Nodes, e, env.Clock.Now().Add(time.Hour)).Action).To(BeEmpty())
		}
	})
	It("should match nodes in a newly constructed cluster", func() {
		managedNode(badNode())
		cs := NewClusterState(ctx, env, cloudProvider, WithClusterOptions(karpentercluster.WithRepairPolicyMatcher(matcher)))
		var matched bool
		for _, e := range cs.NodeClaims.List() {
			matched = matched || repairResult(cs.Nodes, e, env.Clock.Now().Add(24*time.Hour)).Action != ""
		}
		Expect(matched).To(BeTrue())
	})
	It("should not match nodes without a matcher, as when node repair is disabled", func() {
		useMatcher(nil)
		_, node := managedNode(badNode())

		Eventually(linkedNames).Should(ConsistOf(node.Name))
		Consistently(unhealthyNames).Should(BeEmpty())
	})
})

// repairResult is the repair decision for a managed node at now, as disruption's repair resolves it: from the policy
// matches on the entry of the Node its NodeClaim's entry links, with tolerations measured from no earlier than the end
// of the last reboot.
func repairResult(nodes *clusternode.Store, e nodeclaim.Entry, now time.Time) repair.Result {
	if e.Derived.Linked.Node == nil {
		return repair.Result{}
	}
	node, ok := nodes.Get(e.Derived.Linked.Node.Name, client.UnsafeDisableDeepCopy)
	if !ok {
		return repair.Result{}
	}
	var rebootFinishedAt time.Time
	for _, c := range e.Object.Status.Conditions {
		if c.Type == v1.ConditionTypeRebooting && c.Status == metav1.ConditionFalse {
			rebootFinishedAt = c.LastTransitionTime.Time
		}
	}
	return repair.Resolve(node.Derived.RepairPolicyMatches, now, rebootFinishedAt)
}
