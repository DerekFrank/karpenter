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
	"time"

	"k8s.io/utils/clock"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// Deletion is the handle of the deletion marks on NodeClaims' nodes, which the disruption queue takes while a command
// disrupts the nodes. A mark is a permit on the NodeClaim's Derived.Deleting (nodeclaim.Marks), taken only with a
// permit of the node's disruption against its NodePool's disruption budget (DisruptionPermit), a permit on its
// NodePool's Derived.Disruption, which RequestDisruptionPermit also issues alone, for a reboot.
type Deletion struct {
	marks      *nodeclaim.Marks
	nodeClaims nodeclaim.Reader
	disruption *state.Issuer[string, string, *v1.NodePool, Derived, Notes, Disruption]
	clock      clock.Clock
}

// NewDeletion returns the handle of the deletion marks, which marks through marks and issues budget permits through
// disruption, Writers.Disruption, for the NodePools of the NodeClaims nodeClaims holds.
func NewDeletion(clk clock.Clock, nodeClaims nodeclaim.Reader, marks *nodeclaim.Marks,
	disruption *state.Issuer[string, string, *v1.NodePool, Derived, Notes, Disruption]) *Deletion {
	return &Deletion{marks: marks, nodeClaims: nodeClaims, disruption: disruption, clock: clk}
}

// DisruptionPermit is what's permitted for one node a disruption command disrupts: its disruption against its
// NodePool's disruption budget, from RequestDeletionPermit, and then its deletion mark, from Mark. Surrender ends both.
type DisruptionPermit struct {
	deletion      *Deletion
	nodeClaimName string
	ttl           time.Duration
	budget        *state.Permit
	mark          *state.Permit
}

// RequestDeletionPermit requests a permit of the NodeClaim's node as one disrupting in its NodePool's Disruption
// counts while allows accepts the NodePool's entry with it counted, as RequestDisruptionPermit does, for ttl, for a
// command about to disrupt the node, which Marks it once its replacements launch. It returns false, issuing nothing,
// if allows refused or cluster state doesn't hold the NodeClaim.
func (d *Deletion) RequestDeletionPermit(nodeClaimName string, ttl time.Duration, allows func(Entry) bool) (*DisruptionPermit, bool) {
	budget := d.RequestDisruptionPermit(nodeClaimName, ttl, allows)
	if budget == nil {
		return nil, false
	}
	return &DisruptionPermit{deletion: d, nodeClaimName: nodeClaimName, ttl: ttl, budget: budget}, true
}

// Mark marks the node for deletion, for the permit's ttl from now, so it reads as Deleting and its pods as
// reschedulable. It refuses one cluster state no longer holds, and, with refuseNominated, a node nominated for a
// pending pod, under the NodeClaim store's lock, and then surrenders the budget permit, so nothing is permitted, and
// returns false. A caller that disrupts nominated nodes on purpose, as repair does an uninitialized node pods wait
// for, passes false. A node that's being deleted already is marked, and needs no permit.
func (h *DisruptionPermit) Mark(refuseNominated bool) bool {
	mark := h.deletion.marks.Mark(h.nodeClaimName, h.ttl, refuseNominated)
	if mark == nil {
		h.Surrender()
		return false
	}
	h.mark = mark
	return true
}

// Surrender ends the node's deletion mark and its budget permit, for a command that won't disrupt the node. Surrender
// of a nil DisruptionPermit does nothing.
func (h *DisruptionPermit) Surrender() {
	if h == nil {
		return
	}
	h.mark.Surrender()
	h.budget.Surrender()
}
