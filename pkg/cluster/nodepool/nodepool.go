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
	"context"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/once"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// NodePoolEntry is a NodePool's entry.
type Entry = state.Entry[*v1.NodePool, Derived]

type nodePoolStore = state.Store[string, *v1.NodePool, Derived]

// NodePoolFields are the fields derived about each NodePool, on its entry, so that a reservation against the NodePool's
// node limit is admitted atomically with the counts it checks.
//
// The NodeClaim side comes from the NodeClaim store, one Derivation per field, each keyed by the NodeClaim's NodePool
// label. The Node side comes from the Node store, keyed by each Node's NodePool label. The NodeClaim-side field that
// reads the NodeClaim's Node (Disruption.NotReady) reads it from the NodeClaim's own entry, whose Derived.Linked.Node
// the Node store contributes, so it sees a Node change one hop after NodeHealth does: for a moment they can disagree,
// and each converges.
type Derived struct {
	// Usage is what counts against the NodePool's resource limits: the launch capacity of each of its NodeClaims
	// (launchCapacity), its status.capacity once it has launched and before then the largest capacity among the
	// instance types it could launch as, and one resources.Node each; and, in place of a NodeClaim's own until it
	// covers it, what's held for a NodeClaim a controller is about to create, by name: the most it could launch with,
	// and one resources.Node (ReserveResources). A NodeClaim stops counting once it has a deletionTimestamp or its
	// DisruptionReason condition is true. Admission reads only this.
	Usage corev1.ResourceList // bounded: resource names
	// StatusUsage is the NodePool's status.resources: the status.capacity of each of its NodeClaims, launched or not,
	// and one resources.Node each, without what's held or what an in-flight NodeClaim could launch with, so that a
	// NodePool's published usage counts only what its NodeClaims launched, and drops as soon as one is on its way out.
	StatusUsage corev1.ResourceList // bounded: resource names
	// NodeClaims counts the NodePool's NodeClaims, for its node limit and replicas, and the NodeClaims held for by name
	// that a controller is about to create (ReserveReplicas, ReserveReplacements), each active until its NodeClaim
	// counts in its place. A NodeClaim is deleting once it has a deletionTimestamp or its DisruptionReason condition is
	// true, and active otherwise. It counts until it's gone, launched or not, since each holds or will hold an instance
	// against the limit. It isn't Disruption, which counts only the nodes a budget protects. Admission reads only this.
	NodeClaims NodeClaimCounts
	// CreatedNodeClaims is NodeClaims without what's held: the NodePool's NodeClaims alone, for a decision that acts on
	// the NodeClaims that exist, such as a scale-down.
	CreatedNodeClaims NodeClaimCounts
	// Disruption counts the NodePool's nodes for its disruption budgets: only launched NodeClaims that are initialized,
	// rebooting or re-initializing after a reboot, until their instance terminates, disrupting by the deletion mark
	// rather than DisruptionReason. It isn't NodeClaims, which counts every NodeClaim against the node limit.
	Disruption Disruption
	// Drifted counts the NodePool's NodeClaims whose Drifted condition is true, until they're deleting: they have a
	// deletionTimestamp or their instance is terminating.
	Drifted int
	// Cost is what the NodePool's NodeClaims cost per hour: the sum of their NodeClaimDerived.Cost, each until it's
	// gone, summed in millionths so that it returns exactly to what it was once the NodeClaims it added are gone.
	Cost nodeclaim.Cost
	// NodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those with a condition that matches
	// a repair policy, fed by the Node store. A Node counts once cluster state tracks it, and until it's gone.
	NodeHealth node.Counts
	// LegacyNodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those the unhealthy func given
	// to DeriveLegacyNodeHealth accepts, fed by the Node store once a controller calls DeriveLegacyNodeHealth from its
	// Register, and zero otherwise. It isn't NodeHealth, which the repair policy matcher decides.
	LegacyNodeHealth node.Counts
	// DriftBackoff is the NodePool's drift replacement back-off level and its last failure, held by disruption through
	// DriftBackoffs until it resets them, and zero otherwise: no NodePool contributes to it. Read it with
	// DriftBackoffOf.
	DriftBackoff DriftBackoff
	// DriftWindow is the NodePool's drift back-off window, held by disruption through DriftBackoffs until the window's
	// end, its Until, and zero otherwise: no NodePool contributes to it. Read it with DriftBackoffAt.
	DriftWindow DriftWindow
	// Registration is the NodePool's recorded launch outcomes, held by the NodeClaim lifecycle controller through
	// Registrations, and zero otherwise: no NodePool contributes to it. Read it with Registration.
	Registration Registration
}

// NodeClaimCounts are a NodePool's NodeClaims by state.
type NodeClaimCounts struct {
	Active   int
	Deleting int
}

// NodePools holds each NodePool's entry, by name: the NodePool and its NodePoolFields, and what's held against each
// NodePool's node and resource limits for NodeClaims about to be created. Read NodePools through its Reader: Get and
// List return the NodePool, a deep copy unless client.UnsafeDisableDeepCopy, with its fields. Its fields count what
// counts toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
type Store struct {
	state.Reader[string, *v1.NodePool, Derived]
	// store is the NodePool object store, which the NodeClaim and Node Derivations feed.
	store *nodePoolStore
	// usage and counts are the Derivations of Usage and NodeClaims, which hold for NodeClaims about to be created, and
	// disruption the Derivation of Disruption, which holds for NodeClaims about to be disrupted in place.
	usage      *state.Derivation[string, string, *v1.NodePool, Derived, nodeClaimUsage]
	counts     *state.Derivation[string, string, *v1.NodePool, Derived, nodeClaimCount]
	disruption *state.Derivation[string, string, *v1.NodePool, Derived, nodeClaimDisruptionCount]
	nodeClaims *nodeclaim.Store
	// legacyNodeHealth records that DeriveLegacyNodeHealth built LegacyNodeHealth's Derivation.
	legacyNodeHealth once.Built
}

// newNodePools returns the NodePools' entries, derived from the NodeClaim and Node stores. Its NodePool store follows
// from, the newest version of each NodePool. A matcher counts the Nodes whose conditions match a repair policy.
func New(clk clock.Clock, from *overlay.Source, nodeClaims *nodeclaim.Store, nodes *node.Store, matcher *repair.PolicyMatcher) *Store {
	store := state.NewObjectStore[string, *v1.NodePool, Derived](from, state.WithClock(clk))
	expired := state.OnExpire(holds.CountExpiry(metrics.NodePoolClaimStore))
	// Usage reads the instance types an in-flight NodeClaim could launch as from its own entry, so that a publish of one
	// that moves them recounts it one hop later.
	usage := state.DeriveFrom(state.EntryTile(nodeClaims.Reader), store, nodePoolOfNodeClaim, nodeClaimUsageOf,
		func(f *Derived) *corev1.ResourceList { return &f.Usage }, expired)
	state.DeriveFrom(nodeClaims.Objects(), store, nodePoolOfNodeClaimObject, nodeClaimStatusUsageOf,
		func(f *Derived) *corev1.ResourceList { return &f.StatusUsage })
	counts := state.DeriveFrom(nodeClaims.Objects(), store, nodePoolOfNodeClaimObject, nodeClaimCountOf,
		func(f *Derived) *NodeClaimCounts { return &f.NodeClaims }, expired)
	state.DeriveFrom(nodeClaims.Objects(), store, nodePoolOfNodeClaimObject,
		func(_ string, t nodeclaim.Object) nodeClaimCount {
			return countOfNodeClaim(t.Object)
		},
		func(f *Derived) *NodeClaimCounts { return &f.CreatedNodeClaims })
	state.DeriveFrom(nodeClaims.Objects(), store, nodePoolOfNodeClaimObject, nodeClaimDrifted,
		func(f *Derived) *int { return &f.Drifted })
	// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost, so
	// they recompute on every change of its entry.
	disruption := state.DeriveFrom(state.EntryTile(nodeClaims.Reader), store, nodePoolOfNodeClaim, nodeClaimDisruptionOf,
		func(f *Derived) *Disruption { return &f.Disruption }, expired)
	state.DeriveFrom(state.EntryTile(nodeClaims.Reader), store, nodePoolOfNodeClaim,
		func(_ string, e nodeclaim.Entry) costSum { return costSum(nodeclaim.CostOf(e.Derived.Cost)) },
		func(f *Derived) *nodeclaim.Cost { return &f.Cost })
	state.DeriveFrom(nodes.Objects(), store, nodePoolOfNodeObject,
		func(_ string, t node.Object) node.Count {
			return node.NewCount(matcher != nil && matcher.MatchesAny(t.Object))
		},
		func(f *Derived) *node.Counts { return &f.NodeHealth })
	return &Store{Reader: store.Reader, store: store, usage: usage, counts: counts, disruption: disruption, nodeClaims: nodeClaims}
}

// nodePoolOfNodeClaim is the NodePool a NodeClaim counts toward: its NodePool label, for as long as it exists. Each
// field's contribution decides whether it counts there.
func nodePoolOfNodeClaim(_ string, e nodeclaim.Entry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

// nodePoolOfNodeClaimObject is nodePoolOfNodeClaim, of the NodeClaim's object tile.
func nodePoolOfNodeClaimObject(_ string, o nodeclaim.Object) string {
	return o.Object.Labels[v1.NodePoolLabelKey]
}

// nodePoolOfNodeObject is nodePoolOfNode, of the Node's object tile.
func nodePoolOfNodeObject(name string, o node.Object) string { return nodePoolOfNode(name, o.Object) }

// nodePoolOfNode is the NodePool a tracked Node with a NodePool label counts toward.
func nodePoolOfNode(_ string, n *corev1.Node) string {
	if !node.Tracked(n) {
		return ""
	}
	return n.Labels[v1.NodePoolLabelKey]
}

// nodeClaimUsage is a NodeClaim's contribution to its NodePool's Usage or StatusUsage: a capacity and one
// resources.Node while it isn't deleting, and nothing once it is. It also carries what covers what's held for the
// NodeClaim: whether usage counts a capacity, and whether it's deleting.
type nodeClaimUsage struct {
	usage resources.Resources
	// capacityCounted is whether usage counts a capacity of the NodeClaim's, besides its resources.Node.
	capacityCounted bool
	deleting        bool
}

// newNodeClaimUsage returns the contribution of a NodeClaim that counts capacity and one resources.Node.
func newNodeClaimUsage(capacity corev1.ResourceList) nodeClaimUsage {
	return nodeClaimUsage{
		usage:           resources.Resources(lo.Assign(capacity, corev1.ResourceList{resources.Node: resource.MustParse("1")})),
		capacityCounted: len(capacity) > 0,
	}
}

// nodeClaimUsageOf is a NodeClaim's contribution to its NodePool's Usage: its launch capacity (launchCapacity) and one
// resources.Node, while it isn't deleting.
func nodeClaimUsageOf(_ string, e nodeclaim.Entry) nodeClaimUsage {
	if nodeclaim.DeletingForLimits(e.Object) {
		return nodeClaimUsage{deleting: true}
	}
	return newNodeClaimUsage(nodeclaim.LaunchCapacity(e))
}

// nodeClaimStatusUsageOf is a NodeClaim's contribution to its NodePool's StatusUsage: its status.capacity and one
// resources.Node, while it isn't deleting.
func nodeClaimStatusUsageOf(_ string, o nodeclaim.Object) nodeClaimUsage {
	if nodeclaim.DeletingForLimits(o.Object) {
		return nodeClaimUsage{deleting: true}
	}
	return newNodeClaimUsage(o.Object.Status.Capacity)
}

func (c nodeClaimUsage) Update(f corev1.ResourceList, prev nodeClaimUsage) corev1.ResourceList {
	return c.usage.Update(f, prev.usage)
}

func (c nodeClaimUsage) Equal(o nodeClaimUsage) bool {
	return c.capacityCounted == o.capacityCounted && c.deleting == o.deleting && c.usage.Equal(o.usage)
}

// Covers returns whether the NodeClaim's own contribution counts what was held for it: once it counts a capacity, the
// largest it could launch with or its launched capacity, or never will, since it's deleting. Until then what's held,
// the most it could launch with, counts in its place.
func (c nodeClaimUsage) Covers(nodeClaimUsage) bool { return c.capacityCounted || c.deleting }

// nodeClaimCount is a NodeClaim's contribution to its NodePool's NodeClaims counts: one active, or one deleting.
type nodeClaimCount struct {
	active   state.Count
	deleting state.Count
}

func nodeClaimCountOf(_ string, o nodeclaim.Object) nodeClaimCount { return countOfNodeClaim(o.Object) }

func countOfNodeClaim(nodeClaim *v1.NodeClaim) nodeClaimCount {
	if nodeclaim.DeletingForLimits(nodeClaim) {
		return nodeClaimCount{deleting: 1}
	}
	return nodeClaimCount{active: 1}
}

func (c nodeClaimCount) Update(f NodeClaimCounts, prev nodeClaimCount) NodeClaimCounts {
	f.Active = c.active.Update(f.Active, prev.active)
	f.Deleting = c.deleting.Update(f.Deleting, prev.deleting)
	return f
}

// Equal compares the counts directly, so an unchanged contribution costs a comparison and no reflection.
func (c nodeClaimCount) Equal(o nodeClaimCount) bool { return c == o }

// Covers returns true: a NodeClaim counts against the node limit from the moment it exists, active or deleting.
func (nodeClaimCount) Covers(nodeClaimCount) bool { return true }

// nodeClaimDrifted is a NodeClaim's contribution to its NodePool's Drifted count: one while its Drifted condition is
// true and it isn't deleting.
func nodeClaimDrifted(_ string, t nodeclaim.Object) state.Count {
	if nc := t.Object; !nodeclaim.Deleted(nc) && nodeclaim.ConditionTrue(nc, v1.ConditionTypeDrifted) {
		return 1
	}
	return 0
}

// costSum is a contribution of a nodeclaim.Cost to a field that sums every source's. The zero costSum contributes
// nothing.
type costSum nodeclaim.Cost

// Update returns f with x in place of prev.
func (x costSum) Update(f nodeclaim.Cost, prev costSum) nodeclaim.Cost {
	return f + nodeclaim.Cost(x) - nodeclaim.Cost(prev)
}

// Covers returns false: nothing reserves against the field, and a hold of it ends only by Release or expiry.
func (costSum) Covers(costSum) bool { return false }

func (x costSum) Equal(o costSum) bool { return x == o }

// DeriveLegacyNodeHealth keeps Derived.LegacyNodeHealth from now on: the counts of each NodePool's tracked Nodes by
// their NodePool label, and of those unhealthy accepts, for a controller whose idea of unhealthy is its own policy, as
// clusterwide.Store.DeriveNodeHealth keeps the cluster's. It builds a Derivation and an index, so a controller calls it
// from its Register, once per State: a second call panics. unhealthy must be pure: it runs on every change of a Node.
func (n *Store) DeriveLegacyNodeHealth(nodes *node.Store, unhealthy func(*corev1.Node) bool) *node.Unhealthy[string] {
	n.legacyNodeHealth.Build("nodepool.Derived.LegacyNodeHealth")
	state.DeriveFrom(nodes.Objects(), n.store, nodePoolOfNodeObject,
		func(_ string, t node.Object) node.Count {
			return node.NewCount(unhealthy(t.Object))
		},
		func(f *Derived) *node.Counts { return &f.LegacyNodeHealth })
	return node.NewUnhealthy(
		node.NewIndex(nodes, func(name string, e node.Entry) []string {
			np := nodePoolOfNode(name, e.Object)
			if np == "" || !unhealthy(e.Object) {
				return nil
			}
			return []string{np}
		}),
		n.store.Source(state.TileOf(n.store.Reader, func(_ string, e Entry) node.Counts {
			return e.Derived.LegacyNodeHealth
		})),
		func(r reconcile.Request) string { return r.Name },
	)
}

// Start runs the NodePool object store, which State.Register adds to the manager.
func (n *Store) Start(ctx context.Context) error { return n.store.Start(ctx) }

// Close closes the NodePool store.
func (n *Store) Close() { n.store.Close() }
