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

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/state"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// Derive's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

// ClusterDerived are the cluster-wide values: each a named field written by its own Derive, to which a source
// contributes under TheCluster while it meets the field's condition, and nothing under the zero key otherwise.
type ClusterDerived struct {
	// UnlaunchedNodeClaims counts the NodeClaims without a providerID, deleting or not, which a decision that counts
	// the cluster's nodes waits on (NodeClaimsLaunched). It isn't a NodePool's NodeClaims, which split by deletion
	// rather than launch, nor NodePools.UnlaunchedNodeClaims, which leaves out the deleting ones.
	UnlaunchedNodeClaims int
	// LaunchedNodeClaims counts the NodeClaims with a providerID (Launched), in flight and deleting ones included, fed
	// by the NodeClaim store.
	LaunchedNodeClaims int
	// UnmanagedNodes counts the Nodes with neither a NodeClaim owner reference nor the NodePool label (Unmanaged), fed
	// by the Node store.
	UnmanagedNodes int
	// NodeHealth counts the tracked Nodes, and those the unhealthy func given to DeriveNodeHealth accepts, fed by the
	// Node store once a controller calls DeriveNodeHealth from its Register, and zero otherwise.
	NodeHealth NodeCounts
}

// ClusterEntry is the cluster's entry. It exists while something contributes to it, and has no object: its key is
// TheCluster.
type ClusterEntry = state.Entry[struct{}, ClusterDerived, struct{}]

// Clusters is the store of the cluster's one entry.
type Clusters struct {
	state.Reader[Cluster, struct{}, ClusterDerived, struct{}]
	store *state.Store[Cluster, struct{}, ClusterDerived, struct{}]
	// nodeHealth records that DeriveNodeHealth built NodeHealth's Derive.
	nodeHealth builtOnce
}

func newClusters() *Clusters {
	store := state.NewStore[Cluster, struct{}, ClusterDerived, struct{}]()
	return &Clusters{Reader: store.Reader, store: store}
}

// deriveNodeClaims keeps the cluster's NodeClaim counts from the NodeClaim store: each NodeClaim counts one toward
// UnlaunchedNodeClaims until it launches, and toward LaunchedNodeClaims from then on.
func (c *Clusters) deriveNodeClaims(nodeClaims *NodeClaims) {
	launched := func(o nodeClaimObject) bool { return Launched(NodeClaimEntry{Object: o.Object}) }
	state.DeriveFrom(nodeClaims.objects, c.store,
		func(_ string, o nodeClaimObject) Cluster { return lo.Ternary(launched(o), Cluster{}, TheCluster) },
		countOne[nodeClaimObject],
		func(d *ClusterDerived) *int { return &d.UnlaunchedNodeClaims })
	state.DeriveFrom(nodeClaims.objects, c.store,
		func(_ string, o nodeClaimObject) Cluster { return lo.Ternary(launched(o), TheCluster, Cluster{}) },
		countOne[nodeClaimObject],
		func(d *ClusterDerived) *int { return &d.LaunchedNodeClaims })
}

// deriveUnmanagedNodes keeps UnmanagedNodes from the Node store: each unmanaged Node counts one.
func (c *Clusters) deriveUnmanagedNodes(nodes *node.Store) {
	state.DeriveFrom(nodes.Objects(), c.store,
		func(_ string, o nodeObject) Cluster {
			return lo.Ternary(node.Unmanaged(o.Object), TheCluster, Cluster{})
		},
		countOne[nodeObject],
		func(d *ClusterDerived) *int { return &d.UnmanagedNodes })
}

// countOne is a DeriveFrom's contribution of one, whatever its source.
func countOne[T any](string, state.Mosaic[string, T]) state.Count { return 1 }

// NodeClaimsLaunched returns whether every NodeClaim has launched, for a decision that counts the cluster's nodes,
// which waits until none is launching since an unlaunched NodeClaim has no capacity yet. A controller calling it
// declares the NodeClaim store with state.Requires and wakes on LaunchedSource.
func (c *Clusters) NodeClaimsLaunched() bool {
	e, _ := c.Get(TheCluster)
	return e.Derived.UnlaunchedNodeClaims == 0
}

// LaunchedSource is the cluster's counts as a source that wakes, under state.Wake, when NodeClaimsLaunched changes. It
// wakes once the counts hold the change, so a pass it wakes reads NodeClaimsLaunched as the change left it, which a
// wake on the NodeClaim store, delivered before the counts' Derive applies the change, doesn't promise.
func (c *Clusters) LaunchedSource() source.SyncingSource {
	return c.Source(state.SemanticTileOf(c.Reader, func(_ Cluster, e ClusterEntry) any { return e.Derived.UnlaunchedNodeClaims == 0 }))
}
