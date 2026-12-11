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

package node

import (
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"github.com/awslabs/operatorpkg/state"
)

// Counts count the Nodes cluster state tracks, with or without a NodeClaim, and the unhealthy ones among them, as a
// field of the entry they count toward, such as a NodePool's NodeHealth.
//
// +state:equal
type Counts struct {
	Nodes     int
	Unhealthy int
}

// Count is a Node's contribution to its Counts: one node, and one unhealthy node if it's unhealthy. The zero Count
// contributes nothing, so its Update takes prev out.
//
// +state:contribution=sum,into=Counts
type Count struct {
	nodes     state.Count
	unhealthy state.Count
}

// NewCount returns the contribution of a Node, unhealthy or not.
func NewCount(unhealthy bool) Count {
	return Count{nodes: 1, unhealthy: lo.Ternary[state.Count](unhealthy, 1, 0)}
}

// Object is the object subset of a Node's entry, for a DerivedField whose key and contribution read the Node alone.
type Object = state.Object[*corev1.Node]
