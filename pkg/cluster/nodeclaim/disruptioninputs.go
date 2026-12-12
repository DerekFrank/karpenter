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

package nodeclaim

import (
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
)

// DisruptionSource is the NodeClaim store narrowed to what disruption decides on, for the controllers that decide on
// it: disruption, and the pod deletion cost, which ranks the nodes as disruption would disrupt them. It wakes for every
// NodeClaim it holds, then for each one whose inputs change. A managed node's Node is on its NodeClaim's entry; the
// pods bound to it are on the Node's entry, so it wakes on the Node store too, for each managed Node whose pod counts
// change (NodeDisruptionInputs); the repair policies its Node matches are on the Node's entry, which
// node.RepairSource wakes on. The buffer pods the provisioner's last pass placed on each node are on its entry
// too, so a count's change wakes it. It's a state.WakeSource, which enqueues one empty request and folds into another
// Wake, as each of its controllers folds it.
func DisruptionSource(nodeClaims Reader, nodes node.Reader) source.SyncingSource {
	return state.WakeSource(nil, nodeClaims.Source(state.SubsetOf(nodeClaims, disruptionInputsOf)),
		nodes.Source(state.SubsetOf(nodes, nodeDisruptionInputsOf)))
}

// nodeDisruptionInputs are what disruption decides on about a managed Node's entry, the pods bound to it: how many
// there are, which decides whether the Node is empty and what its consolidation reschedules; how many are terminating,
// which no longer reschedule; and how many carry the do-not-disrupt annotation, which blocks the Node. An unmanaged
// Node's are none.
//
// +state:equal
type nodeDisruptionInputs struct {
	Pods             int
	Terminating      int
	DoNotDisruptPods int
}

func nodeDisruptionInputsOf(_ string, e node.Entry) nodeDisruptionInputs {
	if node.OwnerNodeClaim(e.Object) == "" {
		return nodeDisruptionInputs{}
	}
	u := e.Derived.Usage
	return nodeDisruptionInputs{Pods: u.Pods, Terminating: u.Terminating, DoNotDisruptPods: u.DoNotDisrupt}
}

// disruptionInputs are what disruption decides on about each NodeClaim's entry: whether it's a node yet and linked to
// its Node, and the conditions, permits and notes that make it a candidate or keep it from being one; and of its Node, whether
// it has initialized and its do-not-disrupt annotation. The pods bound to the Node are on the Node's entry
// (NodeDisruptionInputs). A NodeClaim's other changes, such as its nomination for a pending pod each scheduling pass, change none of
// them. A pod counts on its Node until it's terminal or gone, so a pod's status, its other labels and annotations, and
// pods waiting to schedule change nothing; nor does the Node's status heartbeat.
//
// +state:equal
type disruptionInputs struct {
	Launched       bool
	Linked         bool
	Deleting       bool
	Drifted        bool
	Consolidatable bool
	Rebooting      bool
	DoNotDisrupt   bool
	BufferPods     int

	Initialized      bool
	NodeDoNotDisrupt bool
}

func disruptionInputsOf(_ string, e Entry) disruptionInputs {
	nc := e.Object
	in := disruptionInputs{
		Launched:       nc.Status.ProviderID != "",
		Linked:         e.Derived.Linked.Node != nil,
		Deleting:       LinkedViewOfNodeClaim(e).Deleting(),
		Drifted:        ConditionTrue(nc, v1.ConditionTypeDrifted),
		Consolidatable: ConditionTrue(nc, v1.ConditionTypeConsolidatable),
		Rebooting:      ConditionTrue(nc, v1.ConditionTypeRebooting),
		DoNotDisrupt:   nc.Annotations[v1.DoNotDisruptAnnotationKey] == "true",
		BufferPods:     int(e.Derived.BufferPods),
	}

	if n := e.Derived.Linked.Node; n != nil {
		in.Initialized = n.Labels[v1.NodeInitializedLabelKey] == "true"
		in.NodeDoNotDisrupt = n.Annotations[v1.DoNotDisruptAnnotationKey] == "true"
	}
	return in
}
