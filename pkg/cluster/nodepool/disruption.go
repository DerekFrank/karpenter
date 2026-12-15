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

// Disruption counts a NodePool's nodes for its disruption budgets, and is a NodeClaim's contribution to them. Each
// NodeClaim's entry holds the Node its owner reference links, so one source decides both counts. The nodes among them
// that are disrupting are Disrupting, a field of its own, on which a NodeClaim about to be disrupted is permitted.
//
// +state:contribution=sum
type Disruption struct {
	// Nodes counts the NodePool's launched NodeClaims that are initialized (their Initialized condition is true),
	// rebooting, or re-initializing after a reboot, until the instance is terminating. A NodeClaim still initializing
	// has no pods scheduled to it yet and counts toward no budget, so that a replacement doesn't round a percentage
	// budget up.
	Nodes int
	// NotReady counts the NodeClaims among Nodes that aren't disrupting and whose linked Node isn't Ready or is
	// missing, which every disruption budget but repair's subtracts.
	NotReady int
}

// Disrupting counts the NodePool's nodes among Disruption.Nodes that are marked for deletion, deleting, rebooting or
// re-initializing after a reboot, which every disruption budget subtracts, and is a NodeClaim's contribution to it: one
// once its deletion mark or its reboot's Rebooting condition reaches cluster state, and nothing before. So it replaces
// the permit RequestDisruptionPermit issued for it in the commit that counts it.
//
// +state:contribution=sum
type Disrupting struct {
	N int
	// NotReady is what the permits count against Disruption.NotReady: minus one for each NodeClaim permitted that
	// Disruption counts as not Ready, which, once it's disrupting, it counts in N alone, so that a permitted NodeClaim
	// counts once toward a budget, as it does once it's disrupting. A NodeClaim's own contribution is zero.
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

// nodeClaimDisruptionOf returns a NodeClaim's contribution to its NodePool's disruption counts, which reads its linked
// Node from its own entry: nothing unless it counts for disruption. A NodeClaim without a linked Node reads as not
// Ready: an initialized NodeClaim's Node has registered, so it has the owner reference that links it, and a missing one
// is gone.
func nodeClaimDisruptionOf(_ string, e nodeclaim.Entry) Disruption {
	if !countsForDisruption(e.Object) {
		return Disruption{}
	}
	if disrupting(e) {
		return Disruption{Nodes: 1}
	}
	if n := e.Derived.Linked.Node; n == nil || nodeutils.GetCondition(n, corev1.NodeReady).Status != corev1.ConditionTrue {
		return Disruption{Nodes: 1, NotReady: 1}
	}
	return Disruption{Nodes: 1}
}

// nodeClaimDisruptingOf returns a NodeClaim's contribution to its NodePool's Disrupting: one while it counts for
// disruption and is disrupting.
func nodeClaimDisruptingOf(_ string, e nodeclaim.Entry) Disrupting {
	if !countsForDisruption(e.Object) || !disrupting(e) {
		return Disrupting{}
	}
	return Disrupting{N: 1}
}

// disrupting returns whether a NodeClaim is disrupting: it's Deleting, its deletion mark among what makes it so, or its
// reboot is disrupting it.
func disrupting(e nodeclaim.Entry) bool {
	return nodeclaim.LinkedViewOfNodeClaim(e).Deleting() || rebootDisrupting(e.Object)
}
