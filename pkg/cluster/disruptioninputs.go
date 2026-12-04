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
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// DisruptionSource is the NodeClaim store narrowed to what disruption decides on, for the controllers that decide on
// it: disruption, and the pod deletion cost, which ranks the nodes as disruption would disrupt them. It enqueues every
// NodeClaim it holds, then each one whose inputs change. A managed node's Node and the pods bound to it are on its
// NodeClaim's entry, so the one store covers them; the repair policies its Node matches are on the Node's entry, which
// Nodes.RepairSource wakes on.
func (n *NodeClaims) DisruptionSource() source.SyncingSource {
	return n.Source(disruptionInputsOf)
}

// RepairSource is the Node store narrowed to how many repair policies each managed Node's conditions match, which
// disruption's repair reads from the Node's entry by following its NodeClaim's link. It enqueues every Node it holds,
// by name, then each managed one whose count of matches changes.
func (n *Nodes) RepairSource() source.SyncingSource {
	return n.Source(func(_ string, e NodeEntry) any {
		return lo.Ternary(OwnerNodeClaim(e.Object) == "", 0, len(e.Derived.RepairPolicyMatches))
	})
}

// disruptionInputs are what disruption decides on about each NodeClaim's entry: whether it's a node yet and linked to
// its Node, and the conditions and intent that make it a candidate or keep it from being one; and of its Node, whether
// it has initialized, its do-not-disrupt annotation, and the pods bound to it: how many there are, which decides whether the Node is empty and what its consolidation reschedules; how many
// are terminating, which no longer reschedule; and how many carry the do-not-disrupt annotation, which blocks the
// Node. A NodeClaim's other changes, such as its nomination for a pending pod each scheduling pass, change none of
// them. A pod counts on its Node until it's terminal or gone, so a pod's status, its other labels and annotations, and
// pods waiting to schedule change nothing; nor does the Node's status heartbeat.
type disruptionInputs struct {
	Launched          bool
	Linked            bool
	Deleting          bool
	MarkedForDeletion bool
	Drifted           bool
	Consolidatable    bool
	Rebooting         bool
	DoNotDisrupt      bool
	BufferPods        bool

	Initialized      bool
	NodeDoNotDisrupt bool
	Pods             int
	Terminating      int
	DoNotDisruptPods int
}

func disruptionInputsOf(_ string, e NodeClaimEntry) any {
	nc := e.Object
	in := disruptionInputs{
		Launched:          nc.Status.ProviderID != "",
		Linked:            e.Derived.Linked.Node != nil,
		Deleting:          !nc.DeletionTimestamp.IsZero() || conditionTrue(nc, v1.ConditionTypeInstanceTerminating),
		MarkedForDeletion: e.Intent.Deletion.Value,
		Drifted:           conditionTrue(nc, v1.ConditionTypeDrifted),
		Consolidatable:    conditionTrue(nc, v1.ConditionTypeConsolidatable),
		Rebooting:         conditionTrue(nc, v1.ConditionTypeRebooting),
		DoNotDisrupt:      nc.Annotations[v1.DoNotDisruptAnnotationKey] == "true",
		BufferPods:        e.Intent.BufferPods.Value > 0,
	}
	if node := e.Derived.Linked.Node; node != nil {
		u := e.Derived.Linked.Usage
		in.Initialized = node.Labels[v1.NodeInitializedLabelKey] == "true"
		in.NodeDoNotDisrupt = node.Annotations[v1.DoNotDisruptAnnotationKey] == "true"
		in.Pods, in.Terminating, in.DoNotDisruptPods = u.Pods, u.Terminating, u.DoNotDisrupt
	}
	return in
}
