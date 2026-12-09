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
	"context"
	"fmt"
	"sync"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/state"
)

// NodeCounts count the Nodes cluster state tracks, with or without a NodeClaim, and the unhealthy ones among them.
type NodeCounts struct {
	Nodes     int
	Unhealthy int
}

// Equal reports whether the counts are the same.
func (n NodeCounts) Equal(o NodeCounts) bool { return n == o }

// nodeCount is a Node's contribution to its counts: one node, and one unhealthy node if it's unhealthy. The zero
// nodeCount contributes nothing, so its Update takes prev out.
type nodeCount struct {
	nodes     state.Count
	unhealthy state.Count
}

func newNodeCount(unhealthy bool) nodeCount {
	return nodeCount{nodes: 1, unhealthy: lo.Ternary[state.Count](unhealthy, 1, 0)}
}

func (n nodeCount) Update(f NodeCounts, prev nodeCount) NodeCounts {
	f.Nodes = n.nodes.Update(f.Nodes, prev.nodes)
	f.Unhealthy = n.unhealthy.Update(f.Unhealthy, prev.unhealthy)
	return f
}

// Covers returns false: nothing reserves against the field, and a hold of it ends only by Release or expiry.
func (nodeCount) Covers(nodeCount) bool { return false }

func (n nodeCount) Equal(o nodeCount) bool { return n == o }

// UnhealthyNodes are the unhealthy Nodes of node health counts a controller derived with its own policy, by the key
// of the entry the counts are on: TheCluster, from Clusters.DeriveNodeHealth, or a NodePool's name, from
// NodePools.DeriveLegacyNodeHealth. Its Source wakes the controller on the Nodes a threshold over the counts may
// hold back from repair, or release.
type UnhealthyNodes[K comparable] struct {
	// byKey indexes each unhealthy Node under the key whose counts count it.
	byKey *node.Index[K]
	// counts is the Source of the store the counts are on, narrowed to the counts: it enqueues a request for the key
	// whose counts changed, which keyOf reads back.
	counts source.SyncingSource
	// keyOf is the key of the counts a request of counts names.
	keyOf func(reconcile.Request) K
}

// builtOnce records that a builder built its field's Derivation, so that a second call, a second controller counting
// the field by its own policy, panics naming the field rather than replace or double the first's counts.
type builtOnce struct {
	mu    sync.Mutex
	built bool
}

// build panics, naming field, if it's been called before.
func (b *builtOnce) build(field string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.built {
		panic(fmt.Sprintf("%s is already derived: its builder was called twice on the same State", field))
	}
	b.built = true
}

// DeriveNodeHealth keeps ClusterDerived.NodeHealth from now on: the counts of the tracked Nodes, and of those unhealthy
// accepts, for a controller whose idea of unhealthy is its own policy, such as legacy repair's replace policies. It
// builds a Derivation and an index, so a controller calls it from its Register, once per State: a second call panics.
// unhealthy must be pure: it runs on every change of a Node.
func (c *Clusters) DeriveNodeHealth(nodes *node.Store, unhealthy func(*corev1.Node) bool) *UnhealthyNodes[Cluster] {
	c.nodeHealth.build("ClusterDerived.NodeHealth")
	state.DeriveFrom(nodes.Objects(), c.store,
		func(_ string, o nodeObject) Cluster { return lo.Ternary(node.Tracked(o.Object), TheCluster, Cluster{}) },
		func(_ string, t nodeObject) nodeCount {
			return newNodeCount(unhealthy(t.Object))
		},
		func(d *ClusterDerived) *NodeCounts { return &d.NodeHealth })
	return &UnhealthyNodes[Cluster]{
		byKey: node.NewIndex(nodes, func(_ string, e node.Entry) []Cluster {
			if !node.Tracked(e.Object) || !unhealthy(e.Object) {
				return nil
			}
			return []Cluster{TheCluster}
		}),
		// The cluster's store is keyed by the synthetic Cluster{}, a Source only under Wake, whose one empty request is
		// the cluster's.
		counts: state.Wake(nil, c.store.Source(state.TileOf(c.store.Reader, func(_ Cluster, e ClusterEntry) NodeCounts {
			return e.Derived.NodeHealth
		}))),
		keyOf: func(reconcile.Request) Cluster { return TheCluster },
	}
}

// DeriveLegacyNodeHealth keeps NodePoolFields.LegacyNodeHealth from now on: the counts of each NodePool's tracked Nodes
// by their NodePool label, and of those unhealthy accepts, for a controller whose idea of unhealthy is its own policy,
// as DeriveNodeHealth keeps the cluster's. It builds a Derivation and an index, so a controller calls it from its
// Register, once per State: a second call panics. unhealthy must be pure: it runs on every change of a Node.
func (n *NodePools) DeriveLegacyNodeHealth(nodes *node.Store, unhealthy func(*corev1.Node) bool) *UnhealthyNodes[string] {
	n.legacyNodeHealth.build("NodePoolFields.LegacyNodeHealth")
	state.DeriveFrom(nodes.Objects(), n.store, nodePoolOfNodeObject,
		func(_ string, t nodeObject) nodeCount {
			return newNodeCount(unhealthy(t.Object))
		},
		func(f *NodePoolFields) *NodeCounts { return &f.LegacyNodeHealth })
	return &UnhealthyNodes[string]{
		byKey: node.NewIndex(nodes, func(name string, e node.Entry) []string {
			np := nodePoolOfNode(name, e.Object)
			if np == "" || !unhealthy(e.Object) {
				return nil
			}
			return []string{np}
		}),
		counts: n.store.Source(state.TileOf(n.store.Reader, func(_ string, e NodePoolEntry) NodeCounts {
			return e.Derived.LegacyNodeHealth
		})),
		keyOf: func(r reconcile.Request) string { return r.Name },
	}
}

// Source enqueues, by name, the unhealthy Nodes counted under a key whenever that key's counts change, and once each
// as it starts. It's the Source of the counts' store narrowed to the counts, on a queue that turns the request for a
// key whose counts changed into the unhealthy Nodes the index holds under the key, so a change reads no other Node.
// It enqueues only the Nodes enqueue accepts, such as a cloud provider's own, while the counts stay over every Node; a
// nil enqueue accepts every Node.
func (u *UnhealthyNodes[K]) Source(enqueue func(*corev1.Node) bool) source.SyncingSource {
	return unhealthySource[K]{u: u, enqueue: enqueue}
}

type unhealthySource[K comparable] struct {
	u       *UnhealthyNodes[K]
	enqueue func(*corev1.Node) bool
}

func (src unhealthySource[K]) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return src.u.counts.Start(ctx, unhealthyQueue[K]{TypedRateLimitingInterface: queue, src: src})
}

// WaitForSync returns once the counts are synced.
func (src unhealthySource[K]) WaitForSync(ctx context.Context) error {
	return src.u.counts.WaitForSync(ctx)
}

// unhealthyQueue is a controller's queue that the counts' Source enqueues on: a request for a key is a request for each
// unhealthy Node under it that enqueue accepts.
type unhealthyQueue[K comparable] struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	src unhealthySource[K]
}

func (q unhealthyQueue[K]) Add(r reconcile.Request) {
	for name, e := range q.src.u.byKey.List(q.src.u.keyOf(r), client.UnsafeDisableDeepCopy) {
		if q.src.enqueue != nil && !q.src.enqueue(e.Object) {
			continue
		}
		q.TypedRateLimitingInterface.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
}
