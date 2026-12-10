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

package disruption

import (
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
)

// NewTestCandidate returns a Candidate of the NodeClaim entry, with only its node and its NodePool, for a spec that
// builds a command by hand.
func NewTestCandidate(entry nodeclaim.Entry, nodePool *v1.NodePool) *Candidate {
	c := newCandidateNode(entry)
	c.NodePool = nodePool
	return c
}

// testCandidate returns a Candidate with only its node: the NodeClaim entry of nodeClaim, linked to node, which may be
// nil for a node in flight.
func testCandidate(nodeClaim *v1.NodeClaim, node *corev1.Node) *Candidate {
	return newCandidateNode(nodeclaim.Entry{Object: nodeClaim, Derived: nodeclaim.Derived{Linked: nodeclaim.LinkedNode{Node: node}}})
}

// NominationUnchecked is whether NewCandidate made the candidate without checking that it isn't nominated, which Mark
// then doesn't refuse.
func (c *Candidate) NominationUnchecked() bool { return c.nominationUnchecked }

// Wakes is the sources Register wakes the controller on, for tests to start on a queue.
func (c *Controller) Wakes() source.SyncingSource { return c.wakes() }

// CoalescedWakes are the wakes Register starts, coalesced to one a period, timed by clk.
func (c *Controller) CoalescedWakes(period time.Duration, clk clock.WithDelayedExecution) source.SyncingSource {
	return utilscontroller.Coalesce(c.wakes(), period, clk)
}

// RevalidationPeriod is revalidationPeriod, for tests.
const RevalidationPeriod = revalidationPeriod

// GetCommands returns the commands in the queue. It returns the queue's own commands, so a spec that edits one races
// the queue.
func (q *Queue) GetCommands() []*Command {
	q.RLock()
	defer q.RUnlock()
	return lo.UniqValues(q.NodeClaimToCommand)
}

// Deletion is the handle of the deletion marks the queue claimed in Register, for a spec that marks a node for deletion
// as another command would, through the queue's own holds.
func (q *Queue) Deletion() *nodepool.Deletion { return q.deletion }
