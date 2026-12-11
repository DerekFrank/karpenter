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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"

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
	// Usage is what counts against the NodePool's resource limits: the status.capacity of each of its NodeClaims, empty
	// while it's in flight, and one resources.Node each; and, in place of a NodeClaim's own until it covers it, what's
	// held for a NodeClaim a controller is about to create, by name: the most it could launch with, and one
	// resources.Node (ReserveResources). A NodeClaim stops counting once it has a deletionTimestamp or its
	// DisruptionReason condition is true. Admission reads only this.
	//
	// +state:holds
	Usage Usage
	// StatusUsage is the NodePool's status.resources: the status.capacity of each of its NodeClaims, launched or not,
	// and one resources.Node each, without what's held, so that a NodePool's published usage counts only what its
	// NodeClaims launched, and drops as soon as one is on its way out.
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

// Entry is a NodePool's entry.
type Entry = NodePoolEntry

// Reader reads the NodePools.
type Reader = NodePoolReader

// Store is the NodePool store.
type Store = NodePoolStore

// Fields are the NodePool's Derived fields.
var Fields = NodePoolFields

// NodeClaimCounts are a NodePool's NodeClaims by state, and a NodeClaim's contribution to them: one active, or one
// deleting. It's its own contribution, so that a NodeClaim about to be created is held on it.
//
// +state:contribution=sum
type NodeClaimCounts struct {
	Active   int
	Deleting int
}

// ByNodeClass indexes the NodePools by the NodeClassRef of their template, which a NodeClass's controllers map its
// changes to its NodePools through, with each kind's Ref of its name. It reads the NodePool alone, so that a write of
// its Derived, such as a NodeClaim's change of its Usage, indexes nothing.
var ByNodeClass = state.IndexOnSubset(func(_ string, e Entry) state.Object[*v1.NodePool] {
	return state.Object[*v1.NodePool]{Object: e.Object}
}, func(_ string, o state.Object[*v1.NodePool]) []v1.NodeClassReference {
	if ref := o.Object.Spec.Template.Spec.NodeClassRef; ref != nil {
		return []v1.NodeClassReference{*ref}
	}
	return nil
})

// New returns the NodePools' entries, derived from the NodeClaim and Node stores. Its NodePool store follows from, the
// newest version of each NodePool. A matcher counts the Nodes whose conditions match a repair policy.
//
// The store holds each NodePool's entry, by name: the NodePool and its Derived fields, and what's held against each
// NodePool's node and resource limits for NodeClaims about to be created. Read it through its Reader: Get and List
// return the NodePool, a deep copy unless client.UnsafeDisableDeepCopy, with its fields. Its fields count what counts
// toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
//
//storelint:builder
func New(g *state.Gate, clk clock.Clock, from *overlay.Source, nodeClaims nodeclaim.Reader, nodes node.Reader, matcher *repair.PolicyMatcher) *Store {
	expired := state.OnExpire(holds.CountExpiry(metrics.NodePoolHoldStore))
	// Usage, Disruption and Cost each read a subset of the NodeClaim's entry, so that a write of it that moves none of
	// what they read, such as a pod binding to its Node, which moves its linked Node's usage alone, recomputes none of
	// them.
	opts := []state.StoreOption{state.WithClock(clk), state.WithIndex(ByNodeClass),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimUsageOf,
			Fields.Usage, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimStatusUsageOf,
			Fields.StatusUsage)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimCountOf,
			Fields.NodeClaims, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimCountOf,
			Fields.CreatedNodeClaims)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimDrifted,
			Fields.Drifted)),
		// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost.
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.EntrySubset(nodeClaims), nodePoolOfNodeClaim,
			nodeClaimDisruptionOf, Fields.Disruption, expired)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.EntrySubset(nodeClaims), nodePoolOfNodeClaim,
			func(_ string, e nodeclaim.Entry) state.Sum[nodeclaim.Cost] {
				return state.Sum[nodeclaim.Cost]{N: nodeclaim.CostOf(e.Derived.Cost)}
			},
			Fields.Cost)),
		state.WithDerived(state.DerivedFieldOf[string, *v1.NodePool](state.ObjectSubset(nodes), nodePoolOfNodeObject,
			func(_ string, t node.Object) node.Count {
				return node.NewCount(matcher != nil && matcher.MatchesAny(t.Object))
			},
			Fields.NodeHealth)),
	}
	return state.NewObjectStore[string, *v1.NodePool, Derived](from, g, opts...)
}

// nodePoolOfNodeClaim is the NodePool a NodeClaim counts toward: its NodePool label, for as long as it exists. Each
// field's contribution decides whether it counts there.
func nodePoolOfNodeClaim(_ string, e nodeclaim.Entry) string {
	return e.Object.Labels[v1.NodePoolLabelKey]
}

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

// newUsage returns the contribution of a NodeClaim that counts capacity and one resources.Node.
func newUsage(capacity corev1.ResourceList) Usage {
	return Usage{Resources: resources.WithNode(capacity), CapacityCounted: len(capacity) > 0}
}

// nodeClaimUsageOf is a NodeClaim's contribution to its NodePool's Usage: its status.capacity and one resources.Node,
// while it isn't deleting.
func nodeClaimUsageOf(_ string, o nodeclaim.Object) Usage {
	if nodeclaim.DeletingForLimits(o.Object) {
		return Usage{Deleting: true}
	}
	return newUsage(o.Object.Status.Capacity)
}

// Update returns f with c's resources in place of prev's.
func (c Usage) Update(f Usage, prev Usage) Usage {
	return Usage{Resources: state.Resources(c.Resources).Update(f.Resources, state.Resources(prev.Resources))}
}

func (c Usage) Equal(o Usage) bool {
	return c.CapacityCounted == o.CapacityCounted && c.Deleting == o.Deleting && state.Resources(c.Resources).Equal(state.Resources(o.Resources))
}

// Covers returns whether the NodeClaim's own contribution counts what was held for it: once it counts its launched
// capacity, or never will, since it's deleting. Until then what's held, the most it could launch with, counts in its
// place.
func (c Usage) Covers(Usage) bool { return c.CapacityCounted || c.Deleting }

// nodeClaimStatusUsageOf is a NodeClaim's contribution to its NodePool's StatusUsage: its status.capacity and one
// resources.Node, while it isn't deleting.
func nodeClaimStatusUsageOf(_ string, o nodeclaim.Object) state.Resources {
	if nodeclaim.DeletingForLimits(o.Object) {
		return nil
	}
	return state.Resources(resources.WithNode(o.Object.Status.Capacity))
}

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
func nodeClaimDrifted(_ string, t nodeclaim.Object) state.Sum[int] {
	nc := t.Object
	return state.CountIf(!nodeclaim.Deleted(nc) && nodeclaim.ConditionTrue(nc, v1.ConditionTypeDrifted))
}
