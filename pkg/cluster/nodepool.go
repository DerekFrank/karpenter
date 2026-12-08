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
	"slices"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// NodePoolEntry is a NodePool's entry.
type NodePoolEntry = state.Entry[*v1.NodePool, NodePoolFields, NodePoolIntent]

// NodePoolIntent is what Karpenter decided about a NodePool. It drops with the NodePool.
type NodePoolIntent struct {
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
	// DriftBackoff is the NodePool's drift replacement back-off level and its last failure, held by disruption through
	// DriftBackoffs until it resets them, and zero otherwise: no NodePool contributes to it. Read it with
	// DriftBackoffOf.
	DriftBackoff DriftBackoff
	// DriftWindow is the NodePool's drift back-off window, held by disruption through DriftBackoffs until the window's
	// end, its Until, and zero otherwise: no NodePool contributes to it. Read it with DriftBackoffAt.
	DriftWindow DriftWindow
}

// NodeClaimCounts are a NodePool's NodeClaims by state.
type NodeClaimCounts struct {
	Active   int
	Deleting int
}

// NodePools holds each NodePool's entry, by name: the NodePool, its NodePoolFields and its NodePoolIntent, and what's
// held against each NodePool's node and resource limits for NodeClaims about to be created. Read NodePools through its Reader: Get and List
// return the NodePool, a deep copy unless client.UnsafeDisableDeepCopy, with its fields. Its fields count what counts
// toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
type NodePools struct {
	state.Reader[string, *v1.NodePool, NodePoolFields, NodePoolIntent]
	// store is the NodePool object store, which the NodeClaim and Node Derives feed.
	store *nodePoolStore
	// usage and counts are the Derives of Usage and NodeClaims, which hold for NodeClaims about to be created, and
	// disruption the Derive of Disruption, which holds for NodeClaims about to be disrupted in place.
	usage      *state.Derivation[string, string, *v1.NodePool, NodePoolFields, NodePoolIntent, nodeClaimUsage]
	counts     *state.Derivation[string, string, *v1.NodePool, NodePoolFields, NodePoolIntent, nodeClaimCount]
	disruption *state.Derivation[string, string, *v1.NodePool, NodePoolFields, NodePoolIntent, nodeClaimDisruptionCount]
	nodeClaims *NodeClaims
	// legacyNodeHealth records that DeriveLegacyNodeHealth built LegacyNodeHealth's Derive.
	legacyNodeHealth builtOnce
	// registrations are the launch outcomes recorded about each NodePool, which the Registrations handle feeds and
	// RegistrationHealth reads.
	registrations *registrationStore
}

// newNodePools returns the NodePools' entries, derived from the NodeClaim and Node stores, and the instance types an
// in-flight NodeClaim could launch as. Its NodePool store follows from, the newest version of each NodePool. A matcher
// counts the Nodes whose conditions match a repair policy.
func newNodePools(clk clock.Clock, from state.Newest, nodeClaims *NodeClaims, nodes *node.Store, instanceTypes *InstanceTypes,
	matcher *repair.PolicyMatcher) *NodePools {
	store := state.NewObjectStore[string, *v1.NodePool, NodePoolFields, NodePoolIntent](from, state.WithClock(clk))
	expired := state.OnExpire(intent.CountHoldExpiry(metrics.NodePoolClaimStore))
	// Usage reads the instance types an in-flight NodeClaim could launch as, so that a publish of one recounts it.
	usage := state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, instanceTypes.nodeClaimUsageOf,
		func(f *NodePoolFields) *corev1.ResourceList { return &f.Usage }, state.Reads(instanceTypes.Reader, launchOptionsOf), expired)
	state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimStatusUsageOf,
		func(f *NodePoolFields) *corev1.ResourceList { return &f.StatusUsage }, state.FromObject())
	counts := state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimCountOf,
		func(f *NodePoolFields) *NodeClaimCounts { return &f.NodeClaims }, state.FromObject(), expired)
	state.DeriveFrom(nodeClaims.objects, store, nodePoolOfNodeClaimObject,
		func(_ string, m state.Mosaic[string, nodeClaimObject]) nodeClaimCount {
			return countOfNodeClaim(m.Source().Object)
		},
		func(f *NodePoolFields) *NodeClaimCounts { return &f.CreatedNodeClaims })
	state.DeriveFrom(nodeClaims.objects, store, nodePoolOfNodeClaimObject, nodeClaimDrifted,
		func(f *NodePoolFields) *int { return &f.Drifted })
	// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost, so
	// they recompute on every change of its entry.
	disruption := state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim, nodeClaimDisruptionOf,
		func(f *NodePoolFields) *NodePoolDisruption { return &f.Disruption }, expired)
	state.Derive(nodeClaims.Reader, store, nodePoolOfNodeClaim,
		func(_ string, e NodeClaimEntry) costSum { return costSum(CostOf(e.Derived.Cost)) },
		func(f *NodePoolFields) *Cost { return &f.Cost })
	state.DeriveFrom(nodes.Objects(), store, nodePoolOfNodeObject,
		func(_ string, m state.Mosaic[string, nodeObject]) nodeCount {
			return newNodeCount(matcher != nil && matcher.MatchesAny(m.Source().Object))
		},
		func(f *NodePoolFields) *NodeCounts { return &f.NodeHealth })
	return &NodePools{Reader: store.Reader, store: store, usage: usage, counts: counts, disruption: disruption, nodeClaims: nodeClaims,
		registrations: newRegistrationStore(store)}
}

// nodePoolOfNodeClaim is the NodePool a NodeClaim counts toward: its NodePool label, for as long as it exists. Each
// field's contribution decides whether it counts there.
func nodePoolOfNodeClaim(_ string, e NodeClaimEntry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

// nodePoolOfNodeClaimObject is nodePoolOfNodeClaim, of the NodeClaim's object tile.
func nodePoolOfNodeClaimObject(_ string, o nodeClaimObject) string {
	return o.Object.Labels[v1.NodePoolLabelKey]
}

// nodeClaimObject and nodeObject are the object tiles of a NodeClaim's and a Node's entry, for a DeriveFrom whose key
// and contribution read the object alone.
type (
	nodeClaimObject = state.Object[*v1.NodeClaim]
	nodeObject      = state.Object[*corev1.Node]
)

// nodePoolOfNodeObject is nodePoolOfNode, of the Node's object tile.
func nodePoolOfNodeObject(name string, o nodeObject) string { return nodePoolOfNode(name, o.Object) }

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
func (i *InstanceTypes) nodeClaimUsageOf(name string, e NodeClaimEntry) nodeClaimUsage {
	if nodeClaimDeleting(e.Object) {
		return nodeClaimUsage{deleting: true}
	}
	return newNodeClaimUsage(i.launchCapacity(name, e))
}

// nodeClaimStatusUsageOf is a NodeClaim's contribution to its NodePool's StatusUsage: its status.capacity and one
// resources.Node, while it isn't deleting.
func nodeClaimStatusUsageOf(_ string, e NodeClaimEntry) nodeClaimUsage {
	if nodeClaimDeleting(e.Object) {
		return nodeClaimUsage{deleting: true}
	}
	return newNodeClaimUsage(e.Object.Status.Capacity)
}

// launchOptionsOf returns the instance types an in-flight NodeClaim could launch as: those of its NodeClass its
// spec.requirements name, In. It's none for a NodeClaim that has launched capacity, is deleting or has no NodeClass,
// or whose requirements don't name its instance types, such as one whose provider picks them.
func launchOptionsOf(_ string, e NodeClaimEntry) []InstanceTypeKey {
	nodeClaim := e.Object
	if len(nodeClaim.Status.Capacity) > 0 || nodeClaimDeleting(nodeClaim) || nodeClaim.Spec.NodeClassRef == nil {
		return nil
	}
	requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	if !requirements.Has(corev1.LabelInstanceTypeStable) {
		return nil
	}
	named := requirements.Get(corev1.LabelInstanceTypeStable)
	if named.Operator() != corev1.NodeSelectorOpIn {
		return nil
	}
	// Sorted, since a set's values come in no order: an unchanged set, as on a status Patch, then compares equal to the
	// keys its Reads indexed it under, and the index has no work.
	names := named.Values()
	slices.Sort(names)
	return lo.Map(names, func(name string, _ int) InstanceTypeKey {
		return InstanceTypeKey{NodeClass: *nodeClaim.Spec.NodeClassRef, Name: name}
	})
}

// launchCapacity returns the capacity a NodeClaim counts against limits: its status.capacity once it has launched,
// and before then the largest capacity of each resource among the instance types it could launch as
// (launchOptionsOf), each with the capacity adjustments of the NodeOverlays its own labels meet applied, which carry
// its NodePool's name and template labels. It's nil while the instance type store doesn't hold every one of them, or
// the NodeClaim names none, so that the NodeClaim counts its resources.Node alone, and what's held for it holds.
func (i *InstanceTypes) launchCapacity(name string, e NodeClaimEntry) corev1.ResourceList {
	if capacity := e.Object.Status.Capacity; len(capacity) > 0 {
		return capacity
	}
	keys := launchOptionsOf(name, e)
	if len(keys) == 0 {
		return nil
	}
	var labels scheduling.Requirements
	capacities := make([]corev1.ResourceList, 0, len(keys))
	for _, key := range keys {
		it, ok := i.Get(key, client.UnsafeDisableDeepCopy)
		if !ok || it.Object.InstanceType == nil {
			return nil
		}
		capacity := it.Object.Capacity
		if len(it.Derived.CapacityOverlays) > 0 {
			if labels == nil {
				labels = scheduling.NewLabelRequirements(e.Object.Labels)
			}
			if adjusted := it.Derived.CapacityOverlays.For(labels); len(adjusted) > 0 {
				capacity = lo.Assign(capacity, adjusted)
			}
		}
		capacities = append(capacities, capacity)
	}
	return resources.MaxResources(capacities...)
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

func nodeClaimCountOf(_ string, e NodeClaimEntry) nodeClaimCount { return countOfNodeClaim(e.Object) }

func countOfNodeClaim(nodeClaim *v1.NodeClaim) nodeClaimCount {
	if nodeClaimDeleting(nodeClaim) {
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
func nodeClaimDrifted(_ string, m state.Mosaic[string, nodeClaimObject]) state.Count {
	if nc := m.Source().Object; !deleted(nc) && conditionTrue(nc, v1.ConditionTypeDrifted) {
		return 1
	}
	return 0
}
