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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// NodePoolFields are the fields derived about each NodePool, on its entry, so that a reservation against the NodePool's
// node limit is admitted atomically with the counts it checks.
//
// The NodeClaim side comes from the NodeClaim store, one DerivedField per field, each keyed by the NodeClaim's NodePool
// label. The Node side comes from the Node store, keyed by each Node's NodePool label. The NodeClaim-side field that
// reads the NodeClaim's Node (Disruption.NotReady) reads it from the NodeClaim's own entry, whose Derived.Linked.Node
// the Node store contributes, so it sees a Node change one hop after NodeHealth does: for a moment they can disagree,
// and each converges.
//
// +state:derived:store=NodePool,key=string,object=*v1.NodePool
type Derived struct {
	// Usage is what counts against the NodePool's resource limits: the launch capacity of each of its NodeClaims
	// (launchCapacity), its status.capacity once it has launched and before then the largest capacity among the
	// instance types it could launch as, and one resources.Node each; and, in place of a NodeClaim's own until it
	// covers it, what's held for a NodeClaim a controller is about to create, by name: the most it could launch with,
	// and one resources.Node (ReserveResources). A NodeClaim stops counting once it has a deletionTimestamp or its
	// DisruptionReason condition is true. Admission reads only this.
	//
	// +state:holds
	Usage Usage
	// StatusUsage is the NodePool's status.resources: the status.capacity of each of its NodeClaims, launched or not,
	// and one resources.Node each, without what's held or what an in-flight NodeClaim could launch with, so that a
	// NodePool's published usage counts only what its NodeClaims launched, and drops as soon as one is on its way out.
	StatusUsage corev1.ResourceList // bounded: resource names
	// NodeClaims counts the NodePool's NodeClaims, for its node limit and replicas, and the NodeClaims held for by name
	// that a controller is about to create (ReserveReplicas, ReserveReplacements), each active until its NodeClaim
	// counts in its place. A NodeClaim is deleting once it has a deletionTimestamp or its DisruptionReason condition is
	// true, and active otherwise. It counts until it's gone, launched or not, since each holds or will hold an instance
	// against the limit. It isn't Disruption, which counts only the nodes a budget protects. Admission reads only this.
	//
	// +state:holds
	NodeClaims NodeClaimCounts
	// CreatedNodeClaims is NodeClaims without what's held: the NodePool's NodeClaims alone, for a decision that acts on
	// the NodeClaims that exist, such as a scale-down.
	CreatedNodeClaims NodeClaimCounts
	// Disruption counts the NodePool's nodes for its disruption budgets: only launched NodeClaims that are initialized,
	// rebooting or re-initializing after a reboot, until their instance terminates, disrupting by the deletion mark
	// rather than DisruptionReason. It isn't NodeClaims, which counts every NodeClaim against the node limit.
	//
	// +state:holds
	Disruption Disruption
	// Drifted counts the NodePool's NodeClaims whose Drifted condition is true, until they're Deleting: they have a
	// deletionTimestamp or their instance is terminating.
	Drifted int
	// Cost is what the NodePool's NodeClaims cost per hour: the sum of their nodeclaim.Derived.Cost, each until it's
	// gone, summed in millionths so that it returns exactly to what it was once the NodeClaims it added are gone.
	Cost nodeclaim.Cost
	// NodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those with a condition that matches
	// a repair policy, fed by the Node store. A Node counts once cluster state tracks it, and until it's gone.
	NodeHealth node.Counts
	// LegacyNodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those the unhealthy func given
	// to cluster.WithLegacyNodeHealth accepts, fed by the Node store, and zero without one.
	// It isn't NodeHealth, which the repair policy matcher decides.
	LegacyNodeHealth node.Counts
	// DriftBackoff is the NodePool's drift replacement back-off level and its last failure, held by disruption through
	// DriftBackoffs until it resets them, and zero otherwise: no NodePool contributes to it. Read it with
	// DriftBackoffOf.
	//
	// +state:holds
	DriftBackoff DriftBackoff
	// DriftWindow is the NodePool's drift back-off window, held by disruption through DriftBackoffs until the window's
	// end, its Until, and zero otherwise: no NodePool contributes to it. Read it with DriftBackoffAt.
	//
	// +state:holds
	DriftWindow DriftWindow
	// Registration is the NodePool's recorded launch outcomes, held by the NodeClaim lifecycle controller through
	// Registrations, and zero otherwise: no NodePool contributes to it. Read it with Registration.
	//
	// +state:holds
	Registration Registration
}

// NodeClaimCounts are a NodePool's NodeClaims by state, and a NodeClaim's contribution to them: one active, or one
// deleting. It's its own contribution, so that a NodeClaim about to be created is held on it.
//
// +state:contribution=sum
type NodeClaimCounts struct {
	Active   int
	Deleting int
}

// ByNodeClass indexes the NodePools by the NodeClassRef of their template, which a NodeClass's controllers map its
// changes to its NodePools through, with each kind's Ref of its name.
var ByNodeClass = state.IndexOn(func(_ string, e Entry) []v1.NodeClassReference {
	if ref := e.Object.Spec.Template.Spec.NodeClassRef; ref != nil {
		return []v1.NodeClassReference{*ref}
	}
	return nil
})

// legacyUnhealthyByNodePool indexes each tracked Node that the legacy unhealthy policy accepts under its NodePool.
func legacyUnhealthyByNodePool(unhealthy func(*corev1.Node) bool) *state.Index[string, *corev1.Node, node.Derived, string] {
	return state.IndexOn(func(name string, e node.Entry) []string {
		np := nodePoolOfNode(name, e.Object)
		if np == "" || !unhealthy(e.Object) {
			return nil
		}
		return []string{np}
	})
}

// NodeIndexes are the indexes the NodePool store's builders put on the Node store, which the Node store is built with:
// with a legacy unhealthy policy, the Nodes it accepts by NodePool.
func NodeIndexes(legacyUnhealthy func(*corev1.Node) bool) (*state.Index[string, *corev1.Node, node.Derived, string], []state.StoreOption) {
	if legacyUnhealthy == nil {
		return nil, nil
	}
	idx := legacyUnhealthyByNodePool(legacyUnhealthy)
	return idx, []state.StoreOption{state.WithIndex(idx)}
}

// New returns the NodePools' entries, derived from the NodeClaim and Node stores. Its NodePool store follows from, the
// newest version of each NodePool. A matcher counts the Nodes whose conditions match a repair policy. A legacyUnhealthy
// policy, with legacyByNodePool, the index of the Nodes it accepts that NodeIndexes built the Node store with, keeps
// LegacyNodeHealth: the counts of each NodePool's tracked Nodes, and of those it accepts. It must be pure: it runs on
// every change of a Node. With a legacyUnhealthy policy, it also returns the unhealthy Nodes of LegacyNodeHealth, and
// nil without one.
//
// The store holds each NodePool's entry, by name: the NodePool and its Derived fields, and what's held against each
// NodePool's node and resource limits for NodeClaims about to be created. Read it through its Reader: Get and List
// return the NodePool, a deep copy unless client.UnsafeDisableDeepCopy, with its fields. Its fields count what counts
// toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
func New(g *state.Gate, clk clock.Clock, from *overlay.Source, nodeClaims nodeclaim.Reader, nodes node.Reader, matcher *repair.PolicyMatcher,
	legacyUnhealthy func(*corev1.Node) bool, legacyByNodePool *state.Index[string, *corev1.Node, node.Derived, string]) (*Store, *node.Unhealthy[string]) {
	expired := state.OnExpire(holds.CountExpiry(metrics.NodePoolHoldStore))
	// Usage reads the largest capacity an in-flight NodeClaim could launch with from its own entry, so that a publish of
	// an instance type that moves it recounts it one hop later. Usage, Disruption and Cost each read a subset of the
	// NodeClaim's entry, so that a write of it that moves none of what they read, such as a pod binding to its Node,
	// which moves its linked Node's usage alone, recomputes none of them.
	opts := []state.StoreOption{state.WithGate(g), state.WithClock(clk), state.WithIndex(ByNodeClass),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.SubsetOf(nodeClaims, usageInputsOf), nodePoolOfInputs[usageInputs],
			nodeClaimUsageOf, Fields.Usage, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimStatusUsageOf,
			Fields.StatusUsage)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimCountOf,
			Fields.NodeClaims, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimCountOf,
			Fields.CreatedNodeClaims)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimDrifted,
			Fields.Drifted)),
		// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost.
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.SubsetOf(nodeClaims, disruptionInputsOf),
			nodePoolOfInputs[disruptionInputs], nodeClaimDisruptionOf, Fields.Disruption, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.SubsetOf(nodeClaims, costInputsOf), nodePoolOfInputs[costInputs],
			func(_ string, in costInputs) costSum { return costSum{cost: nodeclaim.CostOf(in.cost)} },
			Fields.Cost)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodes), nodePoolOfNodeObject,
			func(_ string, t node.Object) node.Count {
				return node.NewCount(matcher != nil && matcher.MatchesAny(t.Object))
			},
			Fields.NodeHealth)),
	}
	if legacyUnhealthy != nil {
		opts = append(opts, state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodes), nodePoolOfNodeObject,
			func(_ string, t node.Object) node.Count { return node.NewCount(legacyUnhealthy(t.Object)) },
			Fields.LegacyNodeHealth)))
	}
	store := state.NewObjectStore[string, *v1.NodePool, Derived](from, opts...)
	if legacyUnhealthy == nil {
		return store, nil
	}
	return store, node.NewUnhealthy(nodes, legacyByNodePool,
		store.Source(state.SubsetOf(store.Reader, func(_ string, e Entry) node.Counts { return e.Derived.LegacyNodeHealth })),
		func(r reconcile.Request) string { return r.Name })
}

// nodePoolOfNodeClaim is the NodePool a NodeClaim counts toward: its NodePool label, for as long as it exists. Each
// field's contribution decides whether it counts there.
func nodePoolOfNodeClaim(_ string, e nodeclaim.Entry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

// claimInputs is a subset of a NodeClaim's entry that holds the NodeClaim.
type claimInputs interface{ claim() *v1.NodeClaim }

// nodePoolOfInputs is nodePoolOfNodeClaim, of a subset of the NodeClaim's entry that holds the NodeClaim.
func nodePoolOfInputs[T claimInputs](_ string, in T) string {
	return in.claim().Labels[v1.NodePoolLabelKey]
}

// usageInputs is the subset of a NodeClaim's entry its contribution to its NodePool's Usage reads: the NodeClaim and its
// Derived.LaunchCapacity, which it counts until it launches (launchCapacity).
//
// +state:equal
type usageInputs struct {
	nodeClaim *v1.NodeClaim
	largest   resources.Resources // bounded: resource names
}

func usageInputsOf(_ string, e nodeclaim.Entry) usageInputs {
	return usageInputs{nodeClaim: e.Object, largest: e.Derived.LaunchCapacity}
}

func (in usageInputs) claim() *v1.NodeClaim { return in.nodeClaim }

// launchCapacity is nodeclaim.LaunchCapacity of the entry in is the subset of.
func (in usageInputs) launchCapacity() corev1.ResourceList {
	if capacity := in.nodeClaim.Status.Capacity; len(capacity) > 0 {
		return capacity
	}
	return corev1.ResourceList(in.largest)
}

// costInputs is the subset of a NodeClaim's entry its contribution to its NodePool's Cost reads: the NodeClaim, for its
// NodePool, and its Derived.Cost.
//
// +state:equal
type costInputs struct {
	nodeClaim *v1.NodeClaim
	cost      float64
}

func costInputsOf(_ string, e nodeclaim.Entry) costInputs {
	return costInputs{nodeClaim: e.Object, cost: e.Derived.Cost}
}

func (in costInputs) claim() *v1.NodeClaim { return in.nodeClaim }

// nodePoolOfNodeClaimObject is nodePoolOfNodeClaim, of the NodeClaim's object subset.
func nodePoolOfNodeClaimObject(_ string, o nodeclaim.Object) string {
	return o.Object.Labels[v1.NodePoolLabelKey]
}

// nodePoolOfNodeObject is nodePoolOfNode, of the Node's object subset.
func nodePoolOfNodeObject(name string, o node.Object) string { return nodePoolOfNode(name, o.Object) }

// nodePoolOfNode is the NodePool a tracked Node with a NodePool label counts toward.
func nodePoolOfNode(_ string, n *corev1.Node) string {
	if !node.Tracked(n) {
		return ""
	}
	return n.Labels[v1.NodePoolLabelKey]
}

// Usage is what counts against a NodePool's resource limits, and a NodeClaim's contribution to it: a capacity and one
// resources.Node while it isn't deleting, and nothing once it is. It's its own contribution, so that what's held for a
// NodeClaim about to be created is held on it. A contribution also carries what covers what's held for the NodeClaim:
// whether it counts a capacity, and whether it's deleting; the field's are false.
type Usage struct {
	Resources corev1.ResourceList // bounded: resource names
	// CapacityCounted is whether Resources counts a capacity of the NodeClaim's, besides its resources.Node.
	CapacityCounted bool
	Deleting        bool
}

// oneNode is the resources.Node of one node, parsed once rather than on each of the contributions that compute it.
var oneNode = resource.MustParse("1")

// newUsage returns the contribution of a NodeClaim that counts capacity and one resources.Node.
func newUsage(capacity corev1.ResourceList) Usage {
	return Usage{
		Resources:       lo.Assign(capacity, corev1.ResourceList{resources.Node: oneNode}),
		CapacityCounted: len(capacity) > 0,
	}
}

// nodeClaimUsageOf is a NodeClaim's contribution to its NodePool's Usage: its launch capacity (launchCapacity) and one
// resources.Node, while it isn't deleting.
func nodeClaimUsageOf(_ string, in usageInputs) Usage {
	if nodeclaim.DeletingForLimits(in.nodeClaim) {
		return Usage{Deleting: true}
	}
	return newUsage(in.launchCapacity())
}

// Update returns f with c's resources in place of prev's.
func (c Usage) Update(f Usage, prev Usage) Usage {
	return Usage{Resources: resources.Resources(c.Resources).UpdateList(f.Resources, resources.Resources(prev.Resources))}
}

func (c Usage) Equal(o Usage) bool {
	return c.CapacityCounted == o.CapacityCounted && c.Deleting == o.Deleting && resources.Resources(c.Resources).Equal(resources.Resources(o.Resources))
}

// Covers returns whether the NodeClaim's own contribution counts what was held for it: once it counts a capacity, the
// largest it could launch with or its launched capacity, or never will, since it's deleting. Until then what's held,
// the most it could launch with, counts in its place.
func (c Usage) Covers(Usage) bool { return c.CapacityCounted || c.Deleting }

// statusUsage is a NodeClaim's contribution to its NodePool's StatusUsage: its status.capacity and one resources.Node,
// while it isn't deleting. Nothing holds StatusUsage.
type statusUsage struct{ usage resources.Resources }

// nodeClaimStatusUsageOf is a NodeClaim's contribution to its NodePool's StatusUsage.
func nodeClaimStatusUsageOf(_ string, o nodeclaim.Object) statusUsage {
	if nodeclaim.DeletingForLimits(o.Object) {
		return statusUsage{}
	}
	return statusUsage{usage: resources.Resources(newUsage(o.Object.Status.Capacity).Resources)}
}

func (c statusUsage) Update(f corev1.ResourceList, prev statusUsage) corev1.ResourceList {
	return c.usage.UpdateList(f, prev.usage)
}

func (c statusUsage) Equal(o statusUsage) bool { return c.usage.Equal(o.usage) }

// Covers returns false: nothing holds StatusUsage.
func (statusUsage) Covers(statusUsage) bool { return false }

func nodeClaimCountOf(_ string, o nodeclaim.Object) NodeClaimCounts {
	return countOfNodeClaim(o.Object)
}

func countOfNodeClaim(nodeClaim *v1.NodeClaim) NodeClaimCounts {
	if nodeclaim.DeletingForLimits(nodeClaim) {
		return NodeClaimCounts{Deleting: 1}
	}
	return NodeClaimCounts{Active: 1}
}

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
//
// +state:contribution=count,into=nodeclaim.Cost
type costSum struct {
	cost nodeclaim.Cost
}
