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

// Package cluster holds the store of the cluster's one entry, TheCluster, the home of every cluster-wide value: each a
// field of its Derived, written by its own DerivedField. See pkg/cluster/AGENTS.md.
package cluster

import (
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// DerivedField's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

// Derived are the cluster-wide values: each a named field written by its own DerivedField, to which a source
// contributes under TheCluster while it meets the field's condition, and nothing under the zero key otherwise.
//
// +state:derived:key=Cluster,object=struct{}
type Derived struct {
	// UnlaunchedNodeClaims counts the NodeClaims without a providerID, deleting or not, which a decision that counts
	// the cluster's nodes waits on (NodeClaimsLaunched). It isn't a NodePool's NodeClaims, which split by deletion
	// rather than launch, nor NodePools.UnlaunchedNodeClaims, which leaves out the deleting ones.
	UnlaunchedNodeClaims int
	// LaunchedNodeClaims counts the NodeClaims with a providerID (nodeclaim.Launched), in flight and deleting ones
	// included, fed by the NodeClaim store. With UnmanagedNodes, it's the nodes cluster state reads (Nodes).
	LaunchedNodeClaims int
	// UnmanagedNodes counts the Nodes with neither a NodeClaim owner reference nor the NodePool label
	// (node.Unmanaged), fed by the Node store.
	UnmanagedNodes int
}

// New returns the store of the cluster's one entry, with its counts: of the NodeClaims from nodeClaims, each counting
// one toward UnlaunchedNodeClaims until it launches and toward LaunchedNodeClaims from then on; and of the unmanaged
// Nodes from nodes.
//
//storelint:builder
func New(nodeClaims nodeclaim.Reader, nodes node.Reader) *Store {
	launched := func(o nodeclaim.Object) bool { return nodeclaim.Launched(nodeclaim.Entry{Object: o.Object}) }
	return state.NewStore[Cluster, struct{}, Derived](
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](state.ObjectSubset(nodeClaims),
			func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), Cluster{}, TheCluster) },
			state.CountOne[string, nodeclaim.Object],
			Fields.UnlaunchedNodeClaims)),
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](state.ObjectSubset(nodeClaims),
			func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), TheCluster, Cluster{}) },
			state.CountOne[string, nodeclaim.Object],
			Fields.LaunchedNodeClaims)),
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](state.ObjectSubset(nodes),
			func(_ string, o node.Object) Cluster {
				return lo.Ternary(node.Unmanaged(o.Object), TheCluster, Cluster{})
			},
			state.CountOne[string, node.Object],
			Fields.UnmanagedNodes)),
	)
}

// Nodes returns how many nodes cluster state reads: the launched NodeClaims, and the unmanaged Nodes.
func Nodes(clusters Reader) int {
	e, _ := clusters.Get(TheCluster)
	return e.Derived.LaunchedNodeClaims + e.Derived.UnmanagedNodes
}

// NodeClaimsLaunched returns whether every NodeClaim has launched, for a decision that counts the cluster's nodes,
// which waits until none is launching since an unlaunched NodeClaim has no capacity yet. A controller calling it
// wakes on LaunchedSource.
func NodeClaimsLaunched(clusters Reader) bool {
	e, _ := clusters.Get(TheCluster)
	return e.Derived.UnlaunchedNodeClaims == 0
}

// LaunchedSource is the cluster's counts as a source that wakes, under state.Wake, when NodeClaimsLaunched changes. It
// wakes once the counts hold the change, so a pass it wakes reads NodeClaimsLaunched as the change left it, which a
// wake on the NodeClaim store, delivered before the counts' DerivedField applies the change, doesn't promise.
func LaunchedSource(clusters Reader) source.SyncingSource {
	return clusters.Source(state.SubsetOf(clusters, func(_ Cluster, e Entry) launched {
		return launched{Launched: e.Derived.UnlaunchedNodeClaims == 0}
	}))
}

// launched is what LaunchedSource reads of the cluster's entry: NodeClaimsLaunched.
//
// +state:equal
type launched struct {
	Launched bool
}
