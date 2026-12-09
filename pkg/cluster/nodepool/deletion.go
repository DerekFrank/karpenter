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

// Deletion is the handle of the deletion marks on NodeClaims' nodes, which the disruption queue holds while a command
// disrupts the nodes. A mark is a hold on the NodeClaim's Derived.Deleting (nodeclaim.Marks), taken only with a hold of
// the node's disruption against its NodePool's disruption budget (DisruptionHold), a hold on its NodePool's
// Derived.Disruption, which ReserveDisruption also holds alone, for a reboot.
type Deletion struct {
	marks      *nodeclaim.Marks
	nodeClaims nodeclaim.Reader
	disruption *state.Holds[string, string, *v1.NodePool, Derived, Disruption]
	clock      clock.Clock
}

// NewDeletion returns the handle of the deletion marks, which marks through marks and holds budgets through disruption,
// the holds of Fields.Disruption its writer claimed, for the NodePools of the NodeClaims nodeClaims holds.
func NewDeletion(clk clock.Clock, nodeClaims nodeclaim.Reader, marks *nodeclaim.Marks,
	disruption *state.Holds[string, string, *v1.NodePool, Derived, Disruption]) *Deletion {
	return &Deletion{marks: marks, nodeClaims: nodeClaims, disruption: disruption, clock: clk}
}

// Marks is the handle of the deletion marks the Deletion marks through, for a spec that takes a mark apart from its
// budget hold.
func (d *Deletion) Marks() *nodeclaim.Marks { return d.marks }

// DisruptionHold is what's held for one node a disruption command disrupts: its disruption against its NodePool's
// disruption budget, from Reserve, and then its deletion mark, from Mark. Release ends both.
type DisruptionHold struct {
	deletion      *Deletion
	nodeClaimName string
	ttl           time.Duration
	budget        *state.Hold
	mark          *state.Hold
}

// Reserve holds the NodeClaim's node as one disrupting in its NodePool's Disruption counts while allows accepts the
// NodePool's entry with it counted, as ReserveDisruption does, for ttl, for a command about to disrupt the
// node, which Marks it once its replacements launch. It returns false, holding nothing, if allows refused or cluster
// state doesn't hold the NodeClaim.
func (d *Deletion) Reserve(nodeClaimName string, ttl time.Duration, allows func(Entry) bool) (*DisruptionHold, bool) {
	budget := d.ReserveDisruption(nodeClaimName, ttl, allows)
	if budget == nil {
		return nil, false
	}
	return &DisruptionHold{deletion: d, nodeClaimName: nodeClaimName, ttl: ttl, budget: budget}, true
}

// Mark marks the node for deletion, for the hold's ttl from now, so it reads as Deleting and its pods as reschedulable.
// It refuses one cluster state no longer holds, and, with refuseNominated, a node nominated for a pending pod, under the
// NodeClaim store's lock, and then releases the budget the hold held, so the hold holds nothing, and returns false. A
// caller that disrupts nominated nodes on purpose, as repair does an uninitialized node pods wait for, passes false. A
// node that's being deleted already is marked, and holds nothing more.
func (h *DisruptionHold) Mark(refuseNominated bool) bool {
	mark := h.deletion.marks.Mark(h.nodeClaimName, h.ttl, refuseNominated)
	if mark == nil {
		h.Release()
		return false
	}
	h.mark = mark
	return true
}

// Release ends the node's deletion mark and its budget hold, for a command that won't disrupt the node. Release of a
// nil DisruptionHold does nothing.
func (h *DisruptionHold) Release() {
	if h == nil {
		return
	}
	h.mark.Release()
	h.budget.Release()
}
