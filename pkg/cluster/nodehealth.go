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

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/state"
)

// NodeCounts count the Nodes cluster state tracks, with or without a NodeClaim, and the unhealthy ones among them.
type NodeCounts struct {
	Nodes     int
	Unhealthy int
}

// nodeHealthKey is what a Node's count goes to: its NodePool's counts, or the cluster's.
type nodeHealthKey struct {
	// NodePool is the Node's NodePool label, for the NodePool's counts.
	NodePool string
	// Cluster is set for the counts of every Node in the cluster.
	Cluster bool
}

// nodeHealthFields are the fields derived under a nodeHealthKey.
type nodeHealthFields struct {
	// Health counts the Nodes under the key, and the unhealthy ones among them.
	Health NodeCounts
}

// NodeHealth keeps NodeCounts per NodePool and across the cluster for a caller's own idea of unhealthy
// (DeriveNodeHealth), derived from the Node store. A Node counts once cluster state tracks it (Tracked), and stops
// counting once it's gone. The counts per NodePool by the repair policy matcher are NodePoolFields.NodeHealth.
type NodeHealth struct {
	store *state.Store[nodeHealthKey, struct{}, nodeHealthFields, struct{}]
	// unhealthyNodes indexes each unhealthy Node under the keys it counts toward: its NodePool's, and the cluster's once
	// tracked.
	unhealthyNodes *state.Index[string, *corev1.Node, NodeDerived, struct{}, nodeHealthKey]
}

// NodePool returns the counts of the Nodes labeled with the NodePool.
func (h *NodeHealth) NodePool(name string) NodeCounts {
	e, _ := h.store.Get(nodeHealthKey{NodePool: name})
	return e.Derived.Health
}

// Cluster returns the counts of every Node in the cluster, managed or not.
func (h *NodeHealth) Cluster() NodeCounts {
	e, _ := h.store.Get(nodeHealthKey{Cluster: true})
	return e.Derived.Health
}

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

// DeriveNodeHealth returns counts of the tracked Nodes, and of those that unhealthy accepts, per NodePool and across
// the cluster, kept from now on, for a caller whose idea of unhealthy isn't the matcher's. It builds a store, so a
// controller calls it from its Register. unhealthy must be pure: it runs on every change of a Node.
func (n *Nodes) DeriveNodeHealth(unhealthy func(*corev1.Node) bool) *NodeHealth {
	h := &NodeHealth{
		store: state.NewStore[nodeHealthKey, struct{}, nodeHealthFields, struct{}](),
		unhealthyNodes: state.NewIndex(n.store, func(_ string, e NodeEntry) []nodeHealthKey {
			if !unhealthy(e.Object) {
				return nil
			}
			var keys []nodeHealthKey
			if np := nodePoolOfNode("", e.Object); np != "" {
				keys = append(keys, nodeHealthKey{NodePool: np})
			}
			if Tracked(e.Object) {
				keys = append(keys, nodeHealthKey{Cluster: true})
			}
			return keys
		}),
	}
	value := func(_ string, e NodeEntry) nodeCount { return newNodeCount(unhealthy(e.Object)) }
	counts := func(f *nodeHealthFields) *NodeCounts { return &f.Health }
	state.Derive(n.Reader, h.store, func(_ string, e NodeEntry) nodeHealthKey {
		if np := nodePoolOfNode("", e.Object); np != "" {
			return nodeHealthKey{NodePool: np}
		}
		return nodeHealthKey{}
	}, value, counts, state.FromObject())
	state.Derive(n.Reader, h.store, func(_ string, e NodeEntry) nodeHealthKey {
		return nodeHealthKey{Cluster: Tracked(e.Object)}
	}, value, counts, state.FromObject())
	return h
}

// Source enqueues, by name, the unhealthy Nodes counted under a NodePool, or across the cluster, whenever those counts
// change: the Nodes a threshold over the counts may hold back from repair, or release. It reads them from the index of
// unhealthy Nodes under the key whose counts changed, so a change reads no other Node. Reader.Source and state.Wake
// can't express it: a Source enqueues the keys of the store that changed, and the counts are keyed by NodePool, not
// by the Nodes it enqueues, while Wake enqueues one empty request. It enqueues only the Nodes enqueue accepts, such as
// a cloud provider's own, while the counts stay over every Node; a nil enqueue accepts every Node.
func (h *NodeHealth) Source(enqueue func(*corev1.Node) bool) source.SyncingSource {
	return nodeHealthSource{h: h, enqueue: enqueue}
}

type nodeHealthSource struct {
	h       *NodeHealth
	enqueue func(*corev1.Node) bool
}

func (src nodeHealthSource) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	h := src.h
	context.AfterFunc(ctx, h.store.Subscribe(func(c state.Change[nodeHealthKey, struct{}, nodeHealthFields, struct{}]) {
		if c.Existed == c.Exists && c.Old.Derived == c.New.Derived {
			return
		}
		for name, e := range h.unhealthyNodes.List(c.Key, client.UnsafeDisableDeepCopy) {
			if src.enqueue != nil && !src.enqueue(e.Object) {
				continue
			}
			queue.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
	}))
	return nil
}

// WaitForSync returns once the counts are synced, as state.Requires waits.
func (src nodeHealthSource) WaitForSync(ctx context.Context) error {
	return state.Requires(src.h.store).WaitForSync(ctx)
}

// NodeHealth returns the counts of the tracked Nodes labeled with the NodePool, and of those with a condition that
// matches a repair policy of the matcher cluster state was built with, regardless of toleration.
func (n *NodePoolState) NodeHealth(nodePoolName string) NodeCounts {
	return n.Fields(nodePoolName).NodeHealth
}
