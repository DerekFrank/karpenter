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
)

// DisruptionSource is the NodeClaim store narrowed to what disruption decides on, for the controllers that decide on
// it: disruption, and the pod deletion cost, which ranks the nodes as disruption would disrupt them. It wakes for every
// NodeClaim it holds, then for each one whose inputs change. A managed node's Node and the pods bound to it are on its
// NodeClaim's entry, so the one store covers them; the repair policies its Node matches are on the Node's entry, which
// node.RepairSource wakes on. The buffer pods the provisioner's last pass placed on each node are on its entry
// too, so a count's change wakes it. It's a state.Wake, which enqueues one empty request and folds into another
// Wake, as each of its controllers folds it.
func DisruptionSource(nodeClaims Reader) source.SyncingSource {
	return state.Wake(nil, nodeClaims.Source(DisruptionInputs.In(nodeClaims)))
}

// DisruptionInputs is what disruption decides on about each NodeClaim's entry, which DisruptionSource wakes on. Its In is
// its Subset of a NodeClaim store.
var DisruptionInputs = state.SubsetSpec[string, *v1.NodeClaim, Derived, disruptionInputs]{Of: disruptionInputsOf}

// disruptionInputs are what disruption decides on about each NodeClaim's entry: whether it's a node yet and linked to
// its Node, and the conditions and holds that make it a candidate or keep it from being one; and of its Node, whether
// it has initialized, its do-not-disrupt annotation, and the pods bound to it: how many there are, which decides whether the Node is empty and what its consolidation reschedules; how many
// are terminating, which no longer reschedule; and how many carry the do-not-disrupt annotation, which blocks the
// Node. A NodeClaim's other changes, such as its nomination for a pending pod each scheduling pass, change none of
// them. A pod counts on its Node until it's terminal or gone, so a pod's status, its other labels and annotations, and
// pods waiting to schedule change nothing; nor does the Node's status heartbeat.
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
	Pods             int
	Terminating      int
	DoNotDisruptPods int
}

// Equal compares the inputs field by field.
func (in disruptionInputs) Equal(o disruptionInputs) bool { return in == o }

func disruptionInputsOf(_ string, e Entry) disruptionInputs {
	nc := e.Object
	in := disruptionInputs{
		Launched:       nc.Status.ProviderID != "",
		Linked:         e.Derived.Linked.Node != nil,
		Deleting:       ViewOfNodeClaim(e).Deleting(),
		Drifted:        ConditionTrue(nc, v1.ConditionTypeDrifted),
		Consolidatable: ConditionTrue(nc, v1.ConditionTypeConsolidatable),
		Rebooting:      ConditionTrue(nc, v1.ConditionTypeRebooting),
		DoNotDisrupt:   nc.Annotations[v1.DoNotDisruptAnnotationKey] == "true",
		BufferPods:     int(e.Derived.BufferPods),
	}

	if node := e.Derived.Linked.Node; node != nil {
		u := e.Derived.Linked.Usage
		in.Initialized = node.Labels[v1.NodeInitializedLabelKey] == "true"
		in.NodeDoNotDisrupt = node.Annotations[v1.DoNotDisruptAnnotationKey] == "true"
		in.Pods, in.Terminating, in.DoNotDisruptPods = u.Pods, u.Terminating, u.DoNotDisrupt
	}
	return in
}
