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

package nodepool

import (
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// Cluster is the cluster as a whole: the key of a singleton entry, which exists while anything counts toward it. A
// DerivedField's zero key contributes to nothing, so the singleton's key is the one non-zero Cluster, TheCluster.
type Cluster struct{ name string }

// TheCluster is the key of the cluster's entry.
var TheCluster = Cluster{name: "cluster"}

// ClusterDerived are the cluster-wide values: each a named field written by its own DerivedField, to which a source
// contributes under TheCluster while it meets the field's condition, and nothing under the zero key otherwise.
//
// +state:derived:store=Cluster,key=Cluster,object=struct{}
type ClusterDerived struct {
	// UnlaunchedNodeClaims counts the NodeClaims without a providerID, deleting or not, which a decision that counts
	// the cluster's nodes waits on (NodeClaimsLaunched). It isn't a NodePool's NodeClaims, which split by deletion
	// rather than launch, nor NodePools.UnlaunchedNodeClaims, which leaves out the deleting ones.
	UnlaunchedNodeClaims int
}

// NewCluster returns the store of the cluster's one entry, with its counts of the NodeClaims from nodeClaims, each
// counting one toward UnlaunchedNodeClaims until it launches.
//
//storelint:builder
func NewCluster(nodeClaims nodeclaim.Reader) *ClusterStore {
	launched := func(o nodeclaim.Object) bool { return nodeclaim.Launched(nodeclaim.Entry{Object: o.Object}) }
	opts := []state.StoreOption{
		state.WithDerived(state.DerivedFieldOf[Cluster, struct{}](state.ObjectSubset(nodeClaims),
			func(_ string, o nodeclaim.Object) Cluster { return lo.Ternary(launched(o), Cluster{}, TheCluster) },
			state.CountOne[string, nodeclaim.Object],
			ClusterFields.UnlaunchedNodeClaims)),
	}
	return state.NewStore[Cluster, struct{}, ClusterDerived](opts...)
}

// NodeClaimsLaunched returns whether every NodeClaim has launched, for a decision that counts the cluster's nodes,
// which waits until none is launching since an unlaunched NodeClaim has no capacity yet. A controller calling it
// wakes on LaunchedSource.
func NodeClaimsLaunched(clusters ClusterReader) bool {
	e, _ := clusters.Get(TheCluster)
	return e.Derived.UnlaunchedNodeClaims == 0
}

// LaunchedSource is the cluster's counts as a source that wakes, under state.Wake, when NodeClaimsLaunched changes. It
// wakes once the counts hold the change, so a pass it wakes reads NodeClaimsLaunched as the change left it, which a
// wake on the NodeClaim store, delivered before the counts' DerivedField applies the change, doesn't promise.
func LaunchedSource(clusters ClusterReader) source.SyncingSource {
	return clusters.Source(state.SubsetOf(clusters, func(_ Cluster, e ClusterEntry) launched {
		return launched{Launched: e.Derived.UnlaunchedNodeClaims == 0}
	}))
}

// launched is what LaunchedSource reads of the cluster's entry: NodeClaimsLaunched.
//
// +state:equal
type launched struct {
	Launched bool
}
