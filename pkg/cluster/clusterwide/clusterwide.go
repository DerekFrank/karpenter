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

package clusterwide

import (
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/once"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/state"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// Derivation's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

// ClusterDerived are the cluster-wide values: each a named field written by its own Derivation, to which a source
// contributes under TheCluster while it meets the field's condition, and nothing under the zero key otherwise.
type Derived struct {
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
	NodeHealth node.Counts
}

// ClusterEntry is the cluster's entry. It exists while something contributes to it, and has no object: its key is
// TheCluster.
type Entry = state.Entry[struct{}, Derived]

// Clusters is the store of the cluster's one entry.
type Store struct {
	state.Reader[Cluster, struct{}, Derived]
	store *state.Store[Cluster, struct{}, Derived]
	// nodeHealth records that DeriveNodeHealth built NodeHealth's Derivation.
	nodeHealth once.Built
}

func New() *Store {
	store := state.NewStore[Cluster, struct{}, Derived]()
	return &Store{Reader: store.Reader, store: store}
}

// DeriveNodeClaims keeps the cluster's NodeClaim counts from the NodeClaim store: each NodeClaim counts one toward
// UnlaunchedNodeClaims until it launches, and toward LaunchedNodeClaims from then on.
func (c *Store) DeriveNodeClaims(nodeClaims *nodeclaim.Store) {
	launched := func(o nodeclaim.Object) bool { return nodeclaim.Launched(nodeclaim.Entry{Object: o.Object}) }
	state.DeriveFrom(nodeClaims.Objects(), c.store,
		func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), Cluster{}, TheCluster) },
		countOne[nodeclaim.Object],
		func(d *Derived) *int { return &d.UnlaunchedNodeClaims })
	state.DeriveFrom(nodeClaims.Objects(), c.store,
		func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), TheCluster, Cluster{}) },
		countOne[nodeclaim.Object],
		func(d *Derived) *int { return &d.LaunchedNodeClaims })
}

// DeriveUnmanagedNodes keeps UnmanagedNodes from the Node store: each unmanaged Node counts one.
func (c *Store) DeriveUnmanagedNodes(nodes *node.Store) {
	state.DeriveFrom(nodes.Objects(), c.store,
		func(_ string, o node.Object) Cluster {
			return lo.Ternary(node.Unmanaged(o.Object), TheCluster, Cluster{})
		},
		countOne[node.Object],
		func(d *Derived) *int { return &d.UnmanagedNodes })
}

// countOne is a DeriveFrom's contribution of one, whatever its source.
func countOne[T any](string, T) state.Count { return 1 }

// NodeClaimsLaunched returns whether every NodeClaim has launched, for a decision that counts the cluster's nodes,
// which waits until none is launching since an unlaunched NodeClaim has no capacity yet. A controller calling it
// declares the NodeClaim store with state.Requires and wakes on LaunchedSource.
func (c *Store) NodeClaimsLaunched() bool {
	e, _ := c.Get(TheCluster)
	return e.Derived.UnlaunchedNodeClaims == 0
}

// LaunchedSource is the cluster's counts as a source that wakes, under state.Wake, when NodeClaimsLaunched changes. It
// wakes once the counts hold the change, so a pass it wakes reads NodeClaimsLaunched as the change left it, which a
// wake on the NodeClaim store, delivered before the counts' Derivation applies the change, doesn't promise.
func (c *Store) LaunchedSource() source.SyncingSource {
	return c.Source(state.SemanticTileOf(c.Reader, func(_ Cluster, e Entry) any { return e.Derived.UnlaunchedNodeClaims == 0 }))
}

// DeriveNodeHealth keeps Derived.NodeHealth from now on: the counts of the tracked Nodes, and of those unhealthy
// accepts, for a controller whose idea of unhealthy is its own policy, such as legacy repair's replace policies. It
// builds a Derivation and an index, so a controller calls it from its Register, once per State: a second call panics.
// unhealthy must be pure: it runs on every change of a Node.
func (c *Store) DeriveNodeHealth(nodes *node.Store, unhealthy func(*corev1.Node) bool) *node.Unhealthy[Cluster] {
	c.nodeHealth.Build("clusterwide.Derived.NodeHealth")
	state.DeriveFrom(nodes.Objects(), c.store,
		func(_ string, o node.Object) Cluster {
			return lo.Ternary(node.Tracked(o.Object), TheCluster, Cluster{})
		},
		func(_ string, t node.Object) node.Count {
			return node.NewCount(unhealthy(t.Object))
		},
		func(d *Derived) *node.Counts { return &d.NodeHealth })
	return node.NewUnhealthy(
		node.NewIndex(nodes, func(_ string, e node.Entry) []Cluster {
			if !node.Tracked(e.Object) || !unhealthy(e.Object) {
				return nil
			}
			return []Cluster{TheCluster}
		}),
		// The cluster's store is keyed by the synthetic Cluster{}, a Source only under Wake, whose one empty request is
		// the cluster's.
		state.Wake(nil, c.store.Source(state.TileOf(c.store.Reader, func(_ Cluster, e Entry) node.Counts {
			return e.Derived.NodeHealth
		}))),
		func(reconcile.Request) Cluster { return TheCluster },
	)
}

// Close closes the cluster's store.
func (c *Store) Close() { c.store.Close() }
