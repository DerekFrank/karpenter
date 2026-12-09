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

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// DerivedField's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the cluster-wide values: each a named field written by its own DerivedField, to which a source
// contributes under TheCluster while it meets the field's condition, and nothing under the zero key otherwise.
//
// +state:derived:store=Cluster,key=Cluster,object=struct{}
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
	// NodeHealth counts the tracked Nodes, and those the legacy unhealthy policy New was given accepts, fed by the Node
	// store, and zero without one.
	NodeHealth node.Counts
}

// Store is the store of the cluster's one entry.
type Store struct {
	Reader
	store *objectStore
	// unhealthy are the unhealthy Nodes of NodeHealth, nil without a legacy unhealthy policy.
	unhealthy *node.Unhealthy[Cluster]
}

// NodeIndexes are the indexes the cluster's store puts on the Node store, which the Node store is built with: with a
// legacy unhealthy policy, the tracked Nodes it accepts under TheCluster.
func NodeIndexes(legacyUnhealthy func(*corev1.Node) bool) (*state.Index[string, *corev1.Node, node.Derived, Cluster], []state.StoreOption) {
	if legacyUnhealthy == nil {
		return nil, nil
	}
	idx := state.IndexOn(func(_ string, e node.Entry) []Cluster {
		if !node.Tracked(e.Object) || !legacyUnhealthy(e.Object) {
			return nil
		}
		return []Cluster{TheCluster}
	})
	return idx, []state.StoreOption{state.WithIndex(idx)}
}

// New returns the store of the cluster's one entry, with its counts: of the NodeClaims from nodeClaims, each counting
// one toward UnlaunchedNodeClaims until it launches and toward LaunchedNodeClaims from then on; of the unmanaged Nodes
// from nodes; and, with a legacyUnhealthy policy and legacyUnhealthyNodes, the index of the Nodes it accepts that
// NodeIndexes built the Node store with, NodeHealth: the tracked Nodes, and those it accepts. legacyUnhealthy must be
// pure: it runs on every change of a Node.
func New(nodeClaims *nodeclaim.Store, nodes *node.Store, legacyUnhealthy func(*corev1.Node) bool,
	legacyUnhealthyNodes *state.Index[string, *corev1.Node, node.Derived, Cluster]) *Store {
	launched := func(o nodeclaim.Object) bool { return nodeclaim.Launched(nodeclaim.Entry{Object: o.Object}) }
	opts := []state.StoreOption{
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](nodeClaims.Objects(),
			func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), Cluster{}, TheCluster) },
			countOne[nodeclaim.Object],
			func(d *Derived) *int { return &d.UnlaunchedNodeClaims })),
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](nodeClaims.Objects(),
			func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), TheCluster, Cluster{}) },
			countOne[nodeclaim.Object],
			func(d *Derived) *int { return &d.LaunchedNodeClaims })),
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](nodes.Objects(),
			func(_ string, o node.Object) Cluster {
				return lo.Ternary(node.Unmanaged(o.Object), TheCluster, Cluster{})
			},
			countOne[node.Object],
			func(d *Derived) *int { return &d.UnmanagedNodes })),
	}
	if legacyUnhealthy != nil {
		opts = append(opts, state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](nodes.Objects(),
			func(_ string, o node.Object) Cluster {
				return lo.Ternary(node.Tracked(o.Object), TheCluster, Cluster{})
			},
			func(_ string, t node.Object) node.Count { return node.NewCount(legacyUnhealthy(t.Object)) },
			func(d *Derived) *node.Counts { return &d.NodeHealth })))
	}
	store := state.NewStore[Cluster, struct{}, Derived](opts...)
	c := &Store{Reader: store.Reader, store: store}
	if legacyUnhealthy != nil {
		c.unhealthy = node.NewUnhealthy(nodes, legacyUnhealthyNodes,
			// The cluster's store is keyed by the synthetic Cluster{}, a Source only under Wake, whose one empty request
			// is the cluster's.
			state.Wake(nil, store.Source(state.SubsetOf(store.Reader, func(_ Cluster, e Entry) node.Counts {
				return e.Derived.NodeHealth
			}))),
			func(reconcile.Request) Cluster { return TheCluster })
	}
	return c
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
// wake on the NodeClaim store, delivered before the counts' DerivedField applies the change, doesn't promise.
func (c *Store) LaunchedSource() source.SyncingSource {
	return c.Source(state.SemanticSubsetOf(c.Reader, func(_ Cluster, e Entry) any { return e.Derived.UnlaunchedNodeClaims == 0 }))
}

// Unhealthy returns the unhealthy Nodes of NodeHealth, the counts of the tracked Nodes and of those the legacy
// unhealthy policy New was given accepts, or nil without one.
func (c *Store) Unhealthy() *node.Unhealthy[Cluster] { return c.unhealthy }

// Close closes the cluster's store.
func (c *Store) Close() { c.store.Close() }
