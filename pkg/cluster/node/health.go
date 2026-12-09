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

package node

import (
	"context"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"
)

// Counts count the Nodes cluster state tracks, with or without a NodeClaim, and the unhealthy ones among them, as a
// field of the entry they count toward, such as a NodePool's NodeHealth or the cluster's.
type Counts struct {
	Nodes     int
	Unhealthy int
}

// Equal reports whether the counts are the same.
func (n Counts) Equal(o Counts) bool { return n == o }

// Count is a Node's contribution to its Counts: one node, and one unhealthy node if it's unhealthy. The zero Count
// contributes nothing, so its Update takes prev out.
type Count struct {
	nodes     state.Count
	unhealthy state.Count
}

// NewCount returns the contribution of a Node, unhealthy or not.
func NewCount(unhealthy bool) Count {
	return Count{nodes: 1, unhealthy: lo.Ternary[state.Count](unhealthy, 1, 0)}
}

func (n Count) Update(f Counts, prev Count) Counts {
	f.Nodes = n.nodes.Update(f.Nodes, prev.nodes)
	f.Unhealthy = n.unhealthy.Update(f.Unhealthy, prev.unhealthy)
	return f
}

// Covers returns false: nothing reserves against the field, and a hold of it ends only by Release or expiry.
func (Count) Covers(Count) bool { return false }

func (n Count) Equal(o Count) bool { return n == o }

// Unhealthy are the unhealthy Nodes of node health counts a controller derived with its own policy, by the key of the
// entry the counts are on: clusterwide.TheCluster, from clusterwide.Store.DeriveNodeHealth, or a NodePool's name, from
// nodepool.Store.DeriveLegacyNodeHealth. Its Source wakes the controller on the Nodes a threshold over the counts may
// hold back from repair, or release.
type Unhealthy[K comparable] struct {
	// byKey indexes each unhealthy Node under the key whose counts count it.
	byKey *state.Index[string, *corev1.Node, Derived, K]
	// nodes is the Node store byKey is built into.
	nodes Reader
	// counts is the Source of the store the counts are on, narrowed to the counts: it enqueues a request for the key
	// whose counts changed, which keyOf reads back.
	counts source.SyncingSource
	// keyOf is the key of the counts a request of counts names.
	keyOf func(reconcile.Request) K
}

// NewUnhealthy returns the unhealthy Nodes byKey, an index the Node store nodes was built with, indexes under the key of
// the counts counts is the Source of, whose
// requests keyOf reads the key of.
func NewUnhealthy[K comparable](nodes Reader, byKey *state.Index[string, *corev1.Node, Derived, K], counts source.SyncingSource,
	keyOf func(reconcile.Request) K) *Unhealthy[K] {
	return &Unhealthy[K]{byKey: byKey, nodes: nodes, counts: counts, keyOf: keyOf}
}

// Source enqueues, by name, the unhealthy Nodes counted under a key whenever that key's counts change, and once each
// as it starts. It's the Source of the counts' store narrowed to the counts, on a queue that turns the request for a
// key whose counts changed into the unhealthy Nodes the index holds under the key, so a change reads no other Node.
// It enqueues only the Nodes enqueue accepts, such as a cloud provider's own, while the counts stay over every Node; a
// nil enqueue accepts every Node.
func (u *Unhealthy[K]) Source(enqueue func(*corev1.Node) bool) source.SyncingSource {
	return unhealthySource[K]{u: u, enqueue: enqueue}
}

type unhealthySource[K comparable] struct {
	u       *Unhealthy[K]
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
	for name, e := range q.src.u.byKey.List(q.src.u.nodes, q.src.u.keyOf(r), client.UnsafeDisableDeepCopy) {
		if q.src.enqueue != nil && !q.src.enqueue(e.Object) {
			continue
		}
		q.TypedRateLimitingInterface.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
}

// Object is the object subset of a Node's entry, for a DerivedField whose key and contribution read the Node alone.
type Object = state.Object[*corev1.Node]
