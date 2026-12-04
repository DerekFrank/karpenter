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

	"sigs.k8s.io/karpenter/pkg/state"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// Derive's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

// ClusterDerived are the cluster-wide counts, derived from the NodeClaim store.
type ClusterDerived struct {
	// UnlaunchedNodeClaims counts the NodeClaims without a providerID, deleting or not, which a decision that counts
	// the cluster's nodes waits on (NodeClaimsLaunched). It isn't a NodePool's NodeClaims, which split by deletion
	// rather than launch, nor NodePoolState.UnlaunchedNodeClaims, which leaves out the deleting ones.
	UnlaunchedNodeClaims int
}

// ClusterEntry is the cluster's entry. It exists while something contributes to it, and has no object: its key is
// TheCluster.
type ClusterEntry = state.Entry[struct{}, ClusterDerived, struct{}]

// Clusters is the store of the cluster's one entry.
type Clusters struct {
	state.Reader[Cluster, struct{}, ClusterDerived, struct{}]
	store *state.Store[Cluster, struct{}, ClusterDerived, struct{}]
}

func newClusters() *Clusters {
	store := state.NewStore[Cluster, struct{}, ClusterDerived, struct{}]()
	return &Clusters{Reader: store.Reader, store: store}
}

// Counts returns the cluster's counts.
func (c *Clusters) Counts() ClusterDerived {
	e, _ := c.Get(TheCluster)
	return e.Derived
}

// derive keeps the cluster's counts from the NodeClaim store: each unlaunched NodeClaim counts one.
func (c *Clusters) derive(nodeClaims *NodeClaims) {
	state.Derive(nodeClaims.Reader, c.store,
		func(_ string, e NodeClaimEntry) Cluster {
			return lo.Ternary(e.Object.Status.ProviderID == "", TheCluster, Cluster{})
		},
		func(string, NodeClaimEntry) state.Count { return 1 },
		func(d *ClusterDerived) *int { return &d.UnlaunchedNodeClaims }, state.FromObject())
}

// NodeClaimsLaunched returns whether every NodeClaim has launched, for a decision that counts the cluster's nodes,
// which waits until none is launching since an unlaunched NodeClaim has no capacity yet. A controller calling it
// declares the NodeClaim store with state.Requires and wakes on NodeClaims.UnlaunchedSource, or on LaunchedSource.
func (c *Clusters) NodeClaimsLaunched() bool { return c.Counts().UnlaunchedNodeClaims == 0 }

// LaunchedSource is the cluster's counts as a source that wakes, under state.Wake, when NodeClaimsLaunched changes. It
// wakes once the counts hold the change, so a pass it wakes reads NodeClaimsLaunched as the change left it, which a
// wake on the NodeClaim store, delivered before the counts' Derive applies the change, doesn't promise.
func (c *Clusters) LaunchedSource() source.SyncingSource {
	return c.Source(func(_ Cluster, e ClusterEntry) any { return e.Derived.UnlaunchedNodeClaims == 0 })
}
