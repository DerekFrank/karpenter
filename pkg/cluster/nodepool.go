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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// NodePoolEntry is a NodePool's entry.
type NodePoolEntry = state.Entry[*v1.NodePool, NodePoolFields, NodePoolIntent]

// NodePoolIntent is what Karpenter decided about a NodePool. It drops with the NodePool.
type NodePoolIntent struct {
	// Registration is the NodePool's recent launch outcomes, recorded by the NodeClaim lifecycle controller through the
	// Registrations handle.
	Registration state.Intended[Registration]
	// DriftBackoff is the NodePool's drift replacement back-off level and its last failure, which hold until they're
	// reset, written by disruption through the DriftBackoffs handle.
	DriftBackoff state.Intended[DriftBackoff]
	// DriftWindow is the level of the NodePool's drift back-off window while it holds, which lapses at the window's
	// end, its Until, written after DriftBackoff.
	DriftWindow state.Intended[int]
}

type nodePoolStore = state.Store[string, *v1.NodePool, NodePoolFields, NodePoolIntent]

// NodePoolFields are the fields derived about each NodePool, on its entry, so that a reservation against the NodePool's
// node limit is admitted atomically with the counts it checks.
//
// The NodeClaim side comes from the NodeClaim store, one Derive per field, each keyed by the NodeClaim's NodePool
// label. The Node side comes from the Node store, keyed by each Node's NodePool label. The NodeClaim-side field that
// reads the NodeClaim's Node (Disruption.NotReady) reads it from the NodeClaim's own entry, whose Derived.Linked.Node
// the Node store contributes, so it sees a Node change one hop after NodeHealth does: for a moment they can disagree,
// and each converges.
type NodePoolFields struct {
	// Usage is the NodePool's status.resources: the status.capacity of each of its NodeClaims, launched or not, and
	// one resources.Node each. A NodeClaim stops counting once it has a deletionTimestamp or its DisruptionReason
	// condition is true, so that a NodePool's published usage drops as soon as a NodeClaim is on its way out.
	Usage corev1.ResourceList // bounded: resource names
	// NodeClaims counts the NodePool's NodeClaims, for its node limit and replicas. A NodeClaim is deleting once it has
	// a deletionTimestamp or its DisruptionReason condition is true, and active otherwise. It counts until it's gone,
	// launched or not, since each holds or will hold an instance against the limit. It isn't Disruption, which counts
	// only the nodes a budget protects.
	NodeClaims NodeClaimCounts
	// Disruption counts the NodePool's nodes for its disruption budgets: only launched NodeClaims that are initialized,
	// rebooting or re-initializing after a reboot, until their instance terminates, disrupting by the deletion mark
	// rather than DisruptionReason. It isn't NodeClaims, which counts every NodeClaim against the node limit.
	Disruption NodePoolDisruption
	// Drifted counts the NodePool's NodeClaims whose Drifted condition is true, until they're deleting: they have a
	// deletionTimestamp or their instance is terminating.
	Drifted int
	// Cost is what the NodePool's NodeClaims cost per hour: the sum of their NodeClaimDerived.Cost, each until it's
	// gone, summed in millionths so that it returns exactly to what it was once the NodeClaims it added are gone.
	Cost Cost
	// NodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those with a condition that matches
	// a repair policy, fed by the Node store. A Node counts once cluster state tracks it, and until it's gone.
	NodeHealth NodeCounts
	// LegacyNodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those the unhealthy func given
	// to DeriveLegacyNodeHealth accepts, fed by the Node store once a controller calls DeriveLegacyNodeHealth from its
	// Register, and zero otherwise. It isn't NodeHealth, which the repair policy matcher decides.
	LegacyNodeHealth NodeCounts
	// Reserved is the number of nodes held against the NodePool's node limit for NodeClaims a controller is creating
	// and NodeClaims doesn't count yet, held by claims.
	Reserved int
	// ReservedResources is what is held against the NodePool's resource limits for NodeClaims a controller is creating
	// and whose launched capacity Usage doesn't count yet: the most each could launch with, and one resources.Node,
	// held by claims.
	ReservedResources corev1.ResourceList // bounded: resource names
}

// NodeClaimCounts are a NodePool's NodeClaims by state.
type NodeClaimCounts struct {
	Active   int
	Deleting int
}

// NodePools holds each NodePool's entry, by name: the NodePool, its NodePoolFields and its NodePoolIntent, and the
// reservations against each NodePool's node and resource limits. Read NodePools through its Reader: Get and List
// return the NodePool, a deep copy unless client.UnsafeDisableDeepCopy, with its fields. Its fields count what counts
// toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
type NodePools struct {
	state.Reader[string, *v1.NodePool, NodePoolFields, NodePoolIntent]
	// store is the NodePool object store, which the NodeClaim and Node Derives feed.
	store *nodePoolStore
	// reservations hold nodes in Reserved against each NodePool's node limit, settled by the NodeClaims counts.
	reservations *state.Earmark[string, string, NodePoolFields, nodeClaimCount, state.Count]
	// resourceReservations hold in ReservedResources against each NodePool's resource limits, admitted against Usage
	// and settled by it.
	resourceReservations *state.Earmark[string, string, NodePoolFields, nodeClaimUsage, resources.Resources]
	nodeClaims           *NodeClaims
	// legacyNodeHealth records that DeriveLegacyNodeHealth built LegacyNodeHealth's Derive.
	legacyNodeHealth builtOnce
}

// newNodePools returns the NodePools' entries, derived from the NodeClaim and Node stores. Its NodePool store
// follows from, the newest version of each NodePool. A matcher counts the Nodes whose conditions match a repair policy.
func newNodePools(clk clock.Clock, from state.Newest, nodeClaims *NodeClaims, nodes *node.Store, matcher *repair.PolicyMatcher) *NodePools {
	store := state.NewObjectStore[string, *v1.NodePool, NodePoolFields, NodePoolIntent](from, state.WithClock(clk))
	usage := state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimUsageOf,
		func(f *NodePoolFields) *corev1.ResourceList { return &f.Usage }, state.FromObject())
	counts := state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimCountOf,
		func(f *NodePoolFields) *NodeClaimCounts { return &f.NodeClaims }, state.FromObject())
	state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimDrifted,
		func(f *NodePoolFields) *int { return &f.Drifted }, state.FromObject())
	// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost, so
	// they recompute on every change of its entry.
	state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimDisruptionOf,
		func(f *NodePoolFields) *NodePoolDisruption { return &f.Disruption })
	state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim,
		func(_ string, e NodeClaimEntry) costSum { return costSum(CostOf(e.Derived.Cost)) },
		func(f *NodePoolFields) *Cost { return &f.Cost })
	state.Derive(nodes.Reader, store, func(name string, e node.Entry) string { return nodePoolOfNode(name, e.Object) },
		func(_ string, e node.Entry) nodeCount {
			return newNodeCount(matcher != nil && matcher.MatchesAny(e.Object))
		},
		func(f *NodePoolFields) *NodeCounts { return &f.NodeHealth }, state.FromObject())
	return &NodePools{
		Reader: store.Reader,
		store:  store,
		// A NodeClaim counts against the node limit as soon as it exists, so the first time the counts see it settles
		// its reservation.
		reservations: state.NewEarmark(counts, func(f *NodePoolFields) *int { return &f.Reserved },
			func(nodeClaimCount) bool { return true },
			ReservationTTL, intent.CountExpiry[string, state.Count](metrics.NodePoolClaimStore),
		),
		// A NodeClaim's Usage counts what a resource reservation held for it once it counts the NodeClaim's launched
		// capacity, or never will once the NodeClaim is deleting. Until then the reservation's resources.Node counts
		// twice, held and counted, which only refuses a later admission.
		resourceReservations: state.NewEarmark(usage, func(f *NodePoolFields) *corev1.ResourceList { return &f.ReservedResources },
			func(c nodeClaimUsage) bool { return c.capacityCounted || c.deleting },
			ReservationTTL, intent.CountExpiry[string, resources.Resources](metrics.NodePoolClaimStore),
		),
		nodeClaims: nodeClaims,
	}
}

// nodePoolOfNodeClaim is the NodePool a NodeClaim counts toward: its NodePool label, for as long as it exists. Each
// field's contribution decides whether it counts there.
func nodePoolOfNodeClaim(_ string, e NodeClaimEntry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

// nodePoolOfNode is the NodePool a tracked Node with a NodePool label counts toward.
func nodePoolOfNode(_ string, n *corev1.Node) string {
	if !node.Tracked(n) {
		return ""
	}
	return n.Labels[v1.NodePoolLabelKey]
}

// nodeClaimDeleting returns whether a NodeClaim counts as deleting toward its NodePool's Usage and NodeClaims: it has a
// deletionTimestamp or its DisruptionReason condition is true.
func nodeClaimDeleting(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() || conditionTrue(nodeClaim, v1.ConditionTypeDisruptionReason)
}

// nodeClaimUsage is a NodeClaim's contribution to its NodePool's Usage: its capacity and one resources.Node while it
// isn't deleting, and nothing once it is. It also carries what settles a resource reservation held for the NodeClaim:
// whether usage counts its launched capacity, and whether it's deleting.
type nodeClaimUsage struct {
	usage resources.Resources
	// capacityCounted is whether usage counts the NodeClaim's launched capacity.
	capacityCounted bool
	deleting        bool
}

func nodeClaimUsageOf(_ string, e NodeClaimEntry) nodeClaimUsage {
	nodeClaim := e.Object
	if nodeClaimDeleting(nodeClaim) {
		return nodeClaimUsage{deleting: true}
	}
	return nodeClaimUsage{
		usage:           resources.Resources(lo.Assign(nodeClaim.Status.Capacity, corev1.ResourceList{resources.Node: resource.MustParse("1")})),
		capacityCounted: len(nodeClaim.Status.Capacity) > 0,
	}
}

func (c nodeClaimUsage) Update(f corev1.ResourceList, prev nodeClaimUsage) corev1.ResourceList {
	return c.usage.Update(f, prev.usage)
}

func (c nodeClaimUsage) Equal(o nodeClaimUsage) bool {
	return c.capacityCounted == o.capacityCounted && c.deleting == o.deleting && c.usage.Equal(o.usage)
}

// nodeClaimCount is a NodeClaim's contribution to its NodePool's NodeClaims counts: one active, or one deleting.
type nodeClaimCount struct {
	active   state.Count
	deleting state.Count
}

func nodeClaimCountOf(_ string, e NodeClaimEntry) nodeClaimCount {
	if nodeClaimDeleting(e.Object) {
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

// nodeClaimDrifted is a NodeClaim's contribution to its NodePool's Drifted count: one while its Drifted condition is
// true and it isn't deleting.
func nodeClaimDrifted(_ string, e NodeClaimEntry) state.Count {
	if !deleted(e.Object) && conditionTrue(e.Object, v1.ConditionTypeDrifted) {
		return 1
	}
	return 0
}
