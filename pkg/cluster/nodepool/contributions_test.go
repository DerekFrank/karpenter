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
		Usage: nodeclaim.LimitUsage{Resources: nodeResources("8")}, NodeClaims: NodeClaimCounts{Active: 3, Deleting: 1},
		Disruption: Disruption{Nodes: 4, NotReady: 2}, Disrupting: Disrupting{N: 1}, Drifted: 1, Cost: nodeclaim.CostOf(1.5),
		NodeHealth: node.Counts{Nodes: 3, Unhealthy: 1},
	}
}

var _ = ginkgo.Describe("NodePool", func() {
	ginkgo.It("should keep the contribution laws for NodePool contributions", func() {
		base := contributionBase()
		for _, b := range []NodeClaimCounts{{}, base.NodeClaims} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, NodeClaimCounts{Active: 1}, NodeClaimCounts{Deleting: 1})
		}
		ready := Disruption{Nodes: 1}
		notReady := Disruption{Nodes: 1, NotReady: 1}
		for _, b := range []Disruption{{}, base.Disruption} {
			for _, pair := range [][2]Disruption{{ready, notReady}, {notReady, {}}, {{}, ready}} {
				statetest.ExpectContribution(ginkgo.GinkgoT(), b, pair[0], pair[1])
			}
		}
		for _, b := range []Disrupting{{}, base.Disrupting} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, Disrupting{}, Disrupting{N: 1})
		}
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
	// counts are a NodeClaim's contributions to its NodePool's Disruption and Disrupting.
	type counts struct {
		Disruption
		Disrupting
	}
	disruptionOf := func(e nodeclaim.Entry) counts {
		return counts{nodeClaimDisruptionOf("", e), nodeClaimDisruptingOf("", e)}
	}
	ginkgo.It("should count a node as disrupting after a successful reboot while it's uninitialized", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonSucceeded, false))).To(Equal(counts{Disruption{Nodes: 1}, Disrupting{N: 1}}))
	})
	ginkgo.It("should count a node normally once it re-initializes after a reboot", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonSucceeded, true))).To(Equal(counts{Disruption: Disruption{Nodes: 1}}))
	})
	ginkgo.It("should not count an uninitialized node after a failed reboot", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionFalse, v1.RebootReasonFailed, false))).To(BeZero())
	})
	ginkgo.It("should count a node as disrupting while its reboot is in progress", func() {
		Expect(disruptionOf(rebooted(metav1.ConditionTrue, v1.RebootReasonIssued, false))).To(Equal(counts{Disruption{Nodes: 1}, Disrupting{N: 1}}))
	})
	ginkgo.It("should not count an uninitialized node that never rebooted", func() {
		Expect(disruptionOf(rebooted("", "", false))).To(BeZero())
	})
})
