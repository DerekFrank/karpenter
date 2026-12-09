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

package nodepool

import (
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

func TestNodePool(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "NodePool")
}

// nodeResources is a node's resources with q CPU, as a NodeClaim contributes them.
func nodeResources(q string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q), resources.Node: resource.MustParse("1")}
}

// contributionBase is a NodePool's fields with every field set, for the contribution laws to hold against.
func contributionBase() Derived {
	return Derived{
		Usage: Usage{Resources: nodeResources("8")}, NodeClaims: NodeClaimCounts{Active: 3, Deleting: 1},
		Disruption: Disruption{Nodes: 4, Disrupting: 1, NotReady: 2}, Drifted: 1, Cost: nodeclaim.CostOf(1.5),
		NodeHealth: node.Counts{Nodes: 3, Unhealthy: 1}, StatusUsage: nodeResources("6"), CreatedNodeClaims: NodeClaimCounts{Active: 2, Deleting: 1},
	}
}

var _ = ginkgo.Describe("NodePool", func() {
	ginkgo.It("should keep the contribution laws for NodePool contributions", func() {
		base := contributionBase()
		launched := Usage{Resources: nodeResources("2"), CapacityCounted: true}
		larger := Usage{Resources: nodeResources("4"), CapacityCounted: true}
		unlaunched := Usage{Resources: corev1.ResourceList{resources.Node: resource.MustParse("1")}}
		// A NodeClaim being deleted contributes no usage.
		deletingUsage := Usage{Deleting: true}
		for _, b := range []Usage{{}, base.Usage} {
			for _, pair := range [][2]Usage{{launched, larger}, {larger, deletingUsage}, {unlaunched, launched}, {deletingUsage, unlaunched}} {
				statetest.ExpectContributionWith(ginkgo.GinkgoT(), Usage.Equal, b, pair[0], pair[1])
			}
		}
		Expect(launched.Covers(unlaunched)).To(BeTrue(), "a launched NodeClaim's usage covers what's held for it")
		Expect(deletingUsage.Covers(unlaunched)).To(BeTrue(), "a deleting NodeClaim's usage, which is nothing, covers what's held for it")
		Expect(unlaunched.Covers(launched)).To(BeFalse(), "an unlaunched NodeClaim's usage covered what's held for it")
		Expect(Usage{}.Covers(unlaunched)).To(BeFalse(), "the zero usage covered a hold")
		for _, b := range []NodeClaimCounts{{}, base.NodeClaims} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, NodeClaimCounts{Active: 1}, NodeClaimCounts{Deleting: 1})
		}
		for _, c := range []NodeClaimCounts{{Active: 1}, {Deleting: 1}} {
			Expect(c.Covers(NodeClaimCounts{Active: 1})).To(BeTrue(), "a NodeClaim's count covers the node held for it")
		}
		ready := Disruption{Nodes: 1}
		notReady := Disruption{Nodes: 1, NotReady: 1}
		disrupting := Disruption{Nodes: 1, Disrupting: 1}
		for _, b := range []Disruption{{}, base.Disruption} {
			for _, pair := range [][2]Disruption{{ready, notReady}, {notReady, disrupting}, {disrupting, ready}} {
				statetest.ExpectContribution(ginkgo.GinkgoT(), b, pair[0], pair[1])
			}
		}
		for _, b := range []nodeclaim.Cost{0, base.Cost} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, costSum{cost: nodeclaim.CostOf(0.1)}, costSum{cost: nodeclaim.CostOf(0.2)})
		}
		for _, b := range []corev1.ResourceList{nil, base.StatusUsage} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, statusUsage{usage: resources.Resources(nodeResources("2"))}, statusUsage{usage: resources.Resources(nodeResources("4"))})
		}
		// A value sets its field, so its laws hold from the zero field, which no contribution leaves behind.
		at := time.Unix(1_700_000_000, 0)
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), DriftBackoff.Equal, DriftBackoff{}, DriftBackoff{Level: 1, LastFailure: at}, DriftBackoff{Level: 2, LastFailure: at.Add(time.Minute)})
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), DriftWindow.Equal, DriftWindow{}, DriftWindow{Level: 1, Until: at}, DriftWindow{Level: 2, Until: at.Add(time.Minute)})
		statetest.ExpectContribution(ginkgo.GinkgoT(), Registration{},
			Registration{RegistrationKey: RegistrationKey{UID: "a", NodePoolGeneration: 1}, Outcomes: []bool{true}},
			Registration{RegistrationKey: RegistrationKey{UID: "a", NodePoolGeneration: 1}, Outcomes: []bool{true, false}, Reason: "r", Message: "m"})
		// A NodeClaim's whole usage leaving drops the resources it zeroes, and an empty NodePool's usage is nil.
		f := Usage{}.Update(launched.Update(Usage{}, Usage{}), launched)
		Expect(f.Resources).To(BeNil(), "usage = %+v once its only NodeClaim left, want nil", f)
	})
})

var _ = ginkgo.Describe("NodePool Disruption Reboot", func() {
	// rebooted returns a launched NodeClaim entry, linked to a Ready Node, whose Rebooting condition carries the
	// status and reason, and whose Initialized condition is true when initialized.
	rebooted := func(rebootStatus metav1.ConditionStatus, reason string, initialized bool) nodeclaim.Entry {
		nc := test.NodeClaim()
		nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
		switch rebootStatus {
		case metav1.ConditionTrue:
			nc.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, reason, "rebooting")
		case metav1.ConditionFalse:
			nc.StatusConditions().SetFalse(v1.ConditionTypeRebooting, reason, "done")
		}
		if initialized {
			nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
		} else {
			nc.StatusConditions().SetUnknownWithReason(v1.ConditionTypeInitialized, v1.RebootReasonRebooting, "node is rebooting")
		}
		node := test.Node()
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		return nodeclaim.Entry{Object: nc, Derived: nodeclaim.Derived{Linked: nodeclaim.LinkedNode{Node: node}}}
	}
	disruptionOf := func(e nodeclaim.Entry) Disruption {
		if !countsForDisruption(e) {
			return Disruption{}
		}
		return nodeClaimDisruption(e, e.Derived.Linked.Node)
	}
	ginkgo.It("should count a node as disrupting after a successful reboot while it's uninitialized", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonSucceeded, false))).To(Equal(Disruption{Nodes: 1, Disrupting: 1}))
	})
	ginkgo.It("should count a node normally once it re-initializes after a reboot", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonSucceeded, true))).To(Equal(Disruption{Nodes: 1}))
	})
	ginkgo.It("should not count an uninitialized node after a failed reboot", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonFailed, false))).To(Equal(Disruption{}))
	})
	ginkgo.It("should count a node as disrupting while its reboot is in progress", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionTrue, v1.RebootReasonIssued, false))).To(Equal(Disruption{Nodes: 1, Disrupting: 1}))
	})
	ginkgo.It("should not count an uninitialized node that never rebooted", func() {
		Expect(disruptionOf(rebooted("", "", false))).To(Equal(Disruption{}))
	})
})
