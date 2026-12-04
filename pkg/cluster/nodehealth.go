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

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
)

// NodeCounts count the Nodes cluster state tracks, with or without a NodeClaim, and the unhealthy ones among them.
type NodeCounts struct {
	Nodes     int
	Unhealthy int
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

// UnhealthyNodes are the unhealthy Nodes of node health counts a controller derived with its own policy, by the key
// of the entry the counts are on: TheCluster, from Clusters.DeriveNodeHealth, or a NodePool's name, from
// NodePoolState.DeriveLegacyNodeHealth. Its Source wakes the controller on the Nodes a threshold over the counts may
// hold back from repair, or release.
type UnhealthyNodes[K comparable] struct {
	// byKey indexes each unhealthy Node under the key whose counts count it.
	byKey *state.Index[string, *corev1.Node, NodeDerived, struct{}, K]
	// subscribe calls its func with the key of each change of the counts, until the func it returns is called.
	subscribe func(func(K)) func()
	// counts is the store the counts are on.
	counts state.Synced
}

// builtOnce records that a builder built its field's Derive, so that a second call, a second controller counting the
// field by its own policy, panics naming the field rather than replace or double the first's counts.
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
// builds a Derive and an index, so a controller calls it from its Register, once per State: a second call panics.
// unhealthy must be pure: it runs on every change of a Node.
func (c *Clusters) DeriveNodeHealth(nodes *Nodes, unhealthy func(*corev1.Node) bool) *UnhealthyNodes[Cluster] {
	c.nodeHealth.build("ClusterDerived.NodeHealth")
	state.Derive(nodes.Reader, c.store,
		func(_ string, e NodeEntry) Cluster { return lo.Ternary(Tracked(e.Object), TheCluster, Cluster{}) },
		func(_ string, e NodeEntry) nodeCount { return newNodeCount(unhealthy(e.Object)) },
		func(d *ClusterDerived) *NodeCounts { return &d.NodeHealth }, state.FromObject())
	return &UnhealthyNodes[Cluster]{
		byKey: state.NewIndex(nodes.store, func(_ string, e NodeEntry) []Cluster {
			if !Tracked(e.Object) || !unhealthy(e.Object) {
				return nil
			}
			return []Cluster{TheCluster}
		}),
		subscribe: func(changed func(Cluster)) func() {
			return c.store.Subscribe(func(ch state.Change[Cluster, struct{}, ClusterDerived, struct{}]) {
				if ch.Old.Derived.NodeHealth != ch.New.Derived.NodeHealth {
					changed(ch.Key)
				}
			})
		},
		counts: c.store,
	}
}

// DeriveLegacyNodeHealth keeps NodePoolFields.LegacyNodeHealth from now on: the counts of each NodePool's tracked Nodes
// by their NodePool label, and of those unhealthy accepts, for a controller whose idea of unhealthy is its own policy,
// as DeriveNodeHealth keeps the cluster's. It builds a Derive and an index, so a controller calls it from its Register,
// once per State: a second call panics. unhealthy must be pure: it runs on every change of a Node.
func (n *NodePoolState) DeriveLegacyNodeHealth(nodes *Nodes, unhealthy func(*corev1.Node) bool) *UnhealthyNodes[string] {
	n.legacyNodeHealth.build("NodePoolFields.LegacyNodeHealth")
	state.Derive(nodes.Reader, n.store,
		func(name string, e NodeEntry) string { return nodePoolOfNode(name, e.Object) },
		func(_ string, e NodeEntry) nodeCount { return newNodeCount(unhealthy(e.Object)) },
		func(f *NodePoolFields) *NodeCounts { return &f.LegacyNodeHealth }, state.FromObject())
	return &UnhealthyNodes[string]{
		byKey: state.NewIndex(nodes.store, func(name string, e NodeEntry) []string {
			np := nodePoolOfNode(name, e.Object)
			if np == "" || !unhealthy(e.Object) {
				return nil
			}
			return []string{np}
		}),
		subscribe: func(changed func(string)) func() {
			return n.store.Subscribe(func(ch state.Change[string, *v1.NodePool, NodePoolFields, NodePoolIntent]) {
				if ch.Old.Derived.LegacyNodeHealth != ch.New.Derived.LegacyNodeHealth {
					changed(ch.Key)
				}
			})
		},
		counts: n.store,
	}
}

// Source enqueues, by name, the unhealthy Nodes counted under a key whenever that key's counts change. It reads them
// from the index of unhealthy Nodes under the key whose counts changed, so a change reads no other Node. Reader.Source
// and state.Wake can't express it: a Source enqueues the keys of the store that changed, and the counts are keyed by
// the cluster or a NodePool, not by the Nodes it enqueues, while Wake enqueues one empty request. It enqueues only the
// Nodes enqueue accepts, such as a cloud provider's own, while the counts stay over every Node; a nil enqueue accepts
// every Node. A NodePool's counts notify only while its NodePool exists.
func (u *UnhealthyNodes[K]) Source(enqueue func(*corev1.Node) bool) source.SyncingSource {
	return unhealthySource[K]{u: u, enqueue: enqueue}
}

type unhealthySource[K comparable] struct {
	u       *UnhealthyNodes[K]
	enqueue func(*corev1.Node) bool
}

func (src unhealthySource[K]) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	context.AfterFunc(ctx, src.u.subscribe(func(key K) {
		for name, e := range src.u.byKey.List(key, client.UnsafeDisableDeepCopy) {
			if src.enqueue != nil && !src.enqueue(e.Object) {
				continue
			}
			queue.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
	}))
	return nil
}

// WaitForSync returns once the counts are synced, as state.Requires waits.
func (src unhealthySource[K]) WaitForSync(ctx context.Context) error {
	return state.Requires(src.u.counts).WaitForSync(ctx)
}

// NodeHealth returns the counts of the tracked Nodes labeled with the NodePool, and of those with a condition that
// matches a repair policy of the matcher cluster state was built with, regardless of toleration.
func (n *NodePoolState) NodeHealth(nodePoolName string) NodeCounts {
	return n.Fields(nodePoolName).NodeHealth
}
