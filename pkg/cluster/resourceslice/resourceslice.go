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

// Package resourceslice holds the ResourceSlice store, whose node-local slices tell whether a Node's DRA drivers have
// published their pools. See pkg/cluster/AGENTS.md.
package resourceslice

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"github.com/samber/lo"
	resourcev1 "k8s.io/api/resource/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
)

// Derived are the fields derived about a ResourceSlice: none.
//
// +state:derived:store=ResourceSlice,key=string,object=*resourcev1.ResourceSlice
type Derived struct{}

// ByNode indexes the ResourceSlices by the Node they're local to (Nodes).
var ByNode = state.IndexOn(func(_ string, e Entry) []string { return Nodes(e.Object) })

// Nodes returns the Nodes the slice is local to: the Node its spec.nodeName pins it to, or a Node owner reference
// names, the two forms node-local DRA drivers use. A cluster-wide slice, such as an AllNodes one, is local to no Node.
func Nodes(slice *resourcev1.ResourceSlice) []string {
	var nodes []string
	if name := lo.FromPtr(slice.Spec.NodeName); name != "" {
		nodes = append(nodes, name)
	}
	for _, ref := range slice.OwnerReferences {
		if ref.Kind == "Node" && ref.Name != "" {
			nodes = append(nodes, ref.Name)
		}
	}
	return nodes
}

// New returns the ResourceSlice store, which follows from, the newest version of each ResourceSlice: State.RegisterHydrators
// starts it only without --ignore-dra-requests, and from is nil otherwise.
//
// The store is the ResourceSlices, by name: an object store, indexed by the Node each is local to (ByNode).
func New(g *state.Gate, from *overlay.Source) *Store {
	return state.NewObjectStore[string, *resourcev1.ResourceSlice, Derived](from, state.WithGate(g), state.WithIndex(ByNode))
}

// OfNode returns the ResourceSlices local to the Node, read-only.
func OfNode(slices Reader, node string) []*resourcev1.ResourceSlice {
	var out []*resourcev1.ResourceSlice
	for _, e := range ByNode.List(slices, node, client.UnsafeDisableDeepCopy) {
		out = append(out, e.Object)
	}
	return out
}
