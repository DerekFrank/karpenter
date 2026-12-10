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
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
)

// Disruption counts a NodePool's nodes for its disruption budgets, and is a NodeClaim's contribution to them, so that a
// NodeClaim about to be disrupted is held on it. Each NodeClaim's entry holds the Node its
// owner reference links, so one source decides all three counts.
type Disruption struct {
	// Nodes counts the NodePool's launched NodeClaims that are initialized (their Initialized condition is true),
	// rebooting, or re-initializing after a reboot, until the instance is terminating. A NodeClaim still initializing
	// has no pods scheduled to it yet and counts toward no budget, so that a replacement doesn't round a percentage
	// budget up.
	Nodes int
	// Disrupting counts the NodeClaims among Nodes that are marked for deletion, deleting, rebooting or
	// re-initializing after a reboot, which every disruption budget subtracts.
	Disrupting int
	// NotReady counts the NodeClaims among Nodes that aren't Disrupting and whose linked Node isn't Ready or is missing,
	// which every disruption budget but repair's subtracts.
	NotReady int
}

// countsForDisruption returns whether a NodeClaim counts toward its NodePool's disruption budgets. A rebooted
// NodeClaim counts until it re-initializes, though it's uninitialized from the reboot's issuance until then. A
// NodeClaim's instance is terminating only once the node is drained and the cloud provider deleted it.
func countsForDisruption(nodeClaim *v1.NodeClaim) bool {
	if nodeClaim.Status.ProviderID == "" || nodeclaim.ConditionTrue(nodeClaim, v1.ConditionTypeInstanceTerminating) {
		return false
	}
	return nodeclaim.ConditionTrue(nodeClaim, v1.ConditionTypeInitialized) || rebootDisrupting(nodeClaim)
}

// rebootDisrupting returns whether a NodeClaim's reboot is still disrupting it: the reboot is in progress, or it
// succeeded and the NodeClaim hasn't re-initialized since. The reboot resets initialization at issuance, and
// initialization re-runs only after the reboot succeeds, so in between the node is neither rebooting nor serving.
// This is unbounded: a NodeClaim whose initialization never completes after a reboot holds its NodePool's budget
// until it initializes or is removed.
func rebootDisrupting(nodeClaim *v1.NodeClaim) bool {
	if nodeclaim.Rebooting(nodeClaim) {
		return true
	}
	if nodeclaim.ConditionTrue(nodeClaim, v1.ConditionTypeInitialized) {
		return false
	}
	cond, ok := lo.Find(nodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeRebooting })
	return ok && cond.Status == metav1.ConditionFalse && cond.Reason == v1.RebootReasonSucceeded
}

// disruptionInputs is the subset of a NodeClaim's entry its contribution to its NodePool's disruption counts reads: the
// NodeClaim, its linked Node, and whether it's deleting, as its view reads it (nodeclaim.NodeView.Deleting), so that a
// write of its entry that moves none of them, such as a pod binding to its Node, recomputes nothing.
//
// +state:equal
type disruptionInputs struct {
	nodeClaim *v1.NodeClaim
	node      *corev1.Node
	deleting  bool
}

func disruptionInputsOf(_ string, e nodeclaim.Entry) disruptionInputs {
	return disruptionInputs{nodeClaim: e.Object, node: e.Derived.Linked.Node, deleting: nodeclaim.ViewOfNodeClaim(e).Deleting()}
}

func (in disruptionInputs) claim() *v1.NodeClaim { return in.nodeClaim }

// nodeClaimDisruptionOf returns a NodeClaim's contribution to its NodePool's disruption counts, which reads its linked
// Node from its own entry: nothing unless it counts for disruption.
func nodeClaimDisruptionOf(_ string, in disruptionInputs) Disruption {
	if !countsForDisruption(in.nodeClaim) {
		return Disruption{}
	}
	return nodeClaimDisruption(in)
}

// Update returns f with c in place of prev, count by count, so the zero Disruption removes prev part by part.
func (c Disruption) Update(f Disruption, prev Disruption) Disruption {
	return Disruption{Nodes: f.Nodes + c.Nodes - prev.Nodes, Disrupting: f.Disrupting + c.Disrupting - prev.Disrupting,
		NotReady: f.NotReady + c.NotReady - prev.NotReady}
}

// Covers returns whether the NodeClaim counts as disrupting itself, as it does once its deletion mark or its reboot's
// Rebooting condition reaches cluster state, or counts toward no budget at all, such as once its instance is
// terminating: what ReserveDisruption holds for it ends in the commit that counts it so, and a NodeClaim that stopped
// counting toward its budget doesn't keep spending it.
func (c Disruption) Covers(Disruption) bool {
	return c.Disrupting != 0 || c.Nodes == 0
}

// Equal compares the counts directly, so an unchanged contribution costs a comparison and no reflection.
func (c Disruption) Equal(o Disruption) bool { return c == o }

// nodeClaimDisruption returns a counted NodeClaim's contribution to its NodePool's disruption counts. A NodeClaim
// without a linked Node reads as not Ready: an initialized NodeClaim's Node has registered, so it has the owner
// reference that links it, and a missing one is gone.
func nodeClaimDisruption(in disruptionInputs) Disruption {
	if in.deleting || rebootDisrupting(in.nodeClaim) {
		return Disruption{Nodes: 1, Disrupting: 1}
	}
	if in.node == nil || nodeutils.GetCondition(in.node, corev1.NodeReady).Status != corev1.ConditionTrue {
		return Disruption{Nodes: 1, NotReady: 1}
	}
	return Disruption{Nodes: 1}
}
