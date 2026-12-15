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

	"sigs.k8s.io/karpenter/pkg/cluster/internal/permits"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/metrics"
)

// Derived are the fields derived about each NodePool, on its entry, so that a permit against the NodePool's
// node limit is admitted atomically with the counts it checks.
//
// The NodeClaim side comes from the NodeClaim store, one Deriver per field, each keyed by the NodeClaim's NodePool
// label. The Node side comes from the Node store, keyed by each Node's NodePool label. The NodeClaim-side field that
// reads the NodeClaim's Node (Disruption.NotReady) reads it from the NodeClaim's own entry, whose Derived.Linked.Node
// the Node store contributes, so it sees a Node change one hop after NodeHealth does: for a moment they can disagree,
// and each converges.
//
// +state:derived:key=string,object=*v1.NodePool,notes=Notes
type Derived struct {
	// Usage is what counts against the NodePool's resource limits: the status.capacity of each of its launched
	// NodeClaims, and one resources.Node each, a NodeClaim counting nothing until it has launched; and, in place of a
	// NodeClaim's own until it counts, what's permitted for a NodeClaim a controller is about to create, by name: the
	// most it could launch with, and one resources.Node (Usage.RequestPermit), which lingers for a NodeClaim that never
	// launches until it goes or LimitPermitTTL passes. A NodeClaim stops counting once it has a deletionTimestamp or its
	// DisruptionReason condition is true. Admission reads only this.
	//
	// +state:permits
	Usage nodeclaim.LimitUsage
	// Resources is what the NodePool's NodeClaims count by their status.capacity alone, launched or not: each one's
	// status.capacity, empty while it's in flight, and one resources.Node (nodeclaim.NodeClaimStatusUsage), until it
	// has a deletionTimestamp or its DisruptionReason condition is true. It's the NodePool's status.resources and
	// status.nodes, and Usage less it is what's permitted for NodeClaims about to be created or in flight (Permitted).
	Resources nodeclaim.LimitUsage
	// NodeClaims counts the NodePool's NodeClaims, for its node limit and replicas, and the NodeClaims permitted by name
	// that a controller is about to create (RequestPermits, RequestReplacementPermits), each active until its NodeClaim
	// counts in its place. A NodeClaim is deleting once it has a deletionTimestamp or its DisruptionReason condition is
	// true, and active otherwise. It counts until it's gone, launched or not, since each has or will have an instance
	// against the limit. It isn't Disruption, which counts only the nodes a budget protects. Admission reads only this.
	// Read WithoutPermits, it's the NodePool's NodeClaims alone, for a decision that acts on the NodeClaims that exist,
	// such as a scale-down.
	//
	// +state:permits
	NodeClaims NodeClaimCounts
	// Disruption counts the NodePool's nodes for its disruption budgets: only launched NodeClaims that are initialized,
	// rebooting or re-initializing after a reboot, until their instance terminates, and those of them not Ready. It
	// isn't NodeClaims, which counts every NodeClaim against the node limit.
	Disruption Disruption
	// Disrupting counts the nodes among Disruption's that are disrupting, by the deletion mark rather than
	// DisruptionReason, or by a reboot; and, in place of a NodeClaim's own until it counts, the NodeClaims a controller
	// is about to disrupt (Deletion.RequestDisruptionPermit), which linger for a NodeClaim whose disruption never
	// reaches cluster state until it goes or the permit's ttl passes.
	//
	// +state:permits
	Disrupting Disrupting
	// Drifted counts the NodePool's NodeClaims whose Drifted condition is true, until they're Deleting: they have a
	// deletionTimestamp or their instance is terminating.
	Drifted int
	// Cost is what the NodePool's NodeClaims cost per hour: the sum of their nodeclaim.Derived.Cost, each until it's
	// gone, summed in millionths so that it returns exactly to what it was once the NodeClaims it added are gone.
	Cost nodeclaim.Cost
	// NodeHealth counts the NodePool's tracked Nodes by their NodePool label, and those with a condition that matches
	// a repair policy, fed by the Node store. A Node counts once cluster state tracks it, and until it's gone.
	NodeHealth node.Counts
}

// Notes are the records about a NodePool that no rebuild from the objects reproduces: its drift back-off and its
// launch outcomes.
type Notes struct {
	// DriftBackoff is the NodePool's drift replacement back-off level and the end of its window, which each failure
	// folds in (DriftFailure), noted by disruption through DriftBackoffs until it resets them, and zero otherwise: no
	// NodePool contributes to it. Read it with DriftBackoffAt.
	//
	// +state:notes,contribution=DriftFailure
	DriftBackoff DriftBackoff
	// Registration is the NodePool's recorded launch outcomes, each Jot folding one in (RegistrationRecord), noted by
	// the NodeClaim lifecycle controller through Registrations, and zero otherwise: no NodePool contributes to it. Read
	// it with Registration.
	//
	// +state:notes,contribution=RegistrationRecord
	Registration Registration
}

// NodeClaimCounts are a NodePool's NodeClaims by state, and a NodeClaim's contribution to them: one active, or one
// deleting. It's its own contribution, so that a NodeClaim about to be created is permitted on it.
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

// Writers are the writers of the NodePools' permit and note fields, each field's one writer, which New attaches to the
// store it builds and cluster.State hands to the controller that writes the field.
type Writers struct {
	// Usage issues the permits against the NodePools' resource limits, for the provisioner (Usage).
	Usage *state.Issuer[string, string, *v1.NodePool, Derived, Notes, nodeclaim.LimitUsage]
	// NodeClaims issues the permits against the NodePools' NodeClaims counts, for static provisioning and disruption
	// (Replicas).
	NodeClaims *state.Issuer[string, string, *v1.NodePool, Derived, Notes, NodeClaimCounts]
	// Disrupting issues the permits against the NodePools' disruption budgets, for the disruption queue (Deletion).
	Disrupting *state.Issuer[string, string, *v1.NodePool, Derived, Notes, Disrupting]
	// DriftBackoff writes the NodePools' drift back-off notes, for disruption (DriftBackoffs).
	DriftBackoff *state.Notetaker[string, *v1.NodePool, Derived, Notes, DriftBackoff, DriftFailure]
	// Registration writes the NodePools' launch outcome notes, for the NodeClaim lifecycle controller (Registrations).
	Registration *state.Notetaker[string, *v1.NodePool, Derived, Notes, Registration, RegistrationRecord]
}

// New returns the NodePools' entries, derived from the NodeClaim and Node stores, and the Writers of their permit and
// note fields. Its NodePool store follows from, the newest version of each NodePool. A matcher counts the Nodes whose conditions match a repair policy.
//
// The store holds each NodePool's entry, by name: the NodePool and its Derived fields, and the permits against each
// NodePool's node and resource limits for NodeClaims about to be created. Read it through its Reader: Get and List
// return the NodePool, the store's own, which a caller changes only through a DeepCopy, with its fields. Its fields count what counts
// toward a NodePool's name whether or not cluster state has seen the NodePool yet: Get returns them with false.
//
//statelint:builder
func New(g *state.Gate, clk clock.Clock, from *overlay.Source, nodeClaims nodeclaim.Reader, nodes node.Reader, matcher *repair.PolicyMatcher) (*Store, Writers) {
	expired := state.OnExpire(permits.CountExpiry(metrics.NodePoolPermitStore))
	w := Writers{
		Usage:        state.IssuerOf(Fields.Usage, expired),
		NodeClaims:   state.IssuerOf(Fields.NodeClaims, expired),
		Disrupting:   state.IssuerOf(Fields.Disrupting, expired),
		DriftBackoff: state.NotetakerOf(Fields.DriftBackoff),
		Registration: state.NotetakerOf(Fields.Registration),
	}
	// Usage, Disruption and Cost each read a subset of the NodeClaim's entry, so that a write of it that moves none of
	// what they read, such as a pod binding to its Node, which moves its linked Node's usage alone, recomputes none of
	// them.
	opts := []state.StoreOption{state.WithClock(clk), state.WithIndex(ByNodeClass),
		state.WithDeriver(state.DeriverOf(state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimUsageOf,
			Fields.Usage)),
		state.WithDeriver(state.DeriverOf(state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimResourcesOf,
			Fields.Resources)),
		state.WithDeriver(state.DeriverOf(state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimCountOf,
			Fields.NodeClaims)),
		state.WithDeriver(state.DeriverOf(state.ObjectSubset(nodeClaims), nodePoolOfNodeClaimObject, nodeClaimDrifted,
			Fields.Drifted)),
		// A NodeClaim's disruption counts read its linked Node and its deletion mark, and its cost its own Derived.Cost.
		state.WithDeriver(state.DeriverOf(nodeClaims, nodePoolOfNodeClaim,
			nodeClaimDisruptionOf, Fields.Disruption)),
		state.WithDeriver(state.DeriverOf(nodeClaims, nodePoolOfNodeClaim,
			nodeClaimDisruptingOf, Fields.Disrupting)),
		state.WithDeriver(state.DeriverOf(nodeClaims, nodePoolOfNodeClaim,
			func(_ string, e nodeclaim.Entry) state.Sum[nodeclaim.Cost] {
				return state.Sum[nodeclaim.Cost]{N: nodeclaim.CostOf(e.Derived.Cost)}
			},
			Fields.Cost)),
		state.WithDeriver(state.DeriverOf(state.ObjectSubset(nodes), nodePoolOfNodeObject,
			func(_ string, t node.Object) node.Count {
				return node.NewCount(matcher != nil && matcher.MatchesAny(t.Object))
			},
			Fields.NodeHealth)),
	}
	opts = append(opts, state.WithIssuer(w.Usage), state.WithIssuer(w.NodeClaims), state.WithIssuer(w.Disrupting),
		state.WithNotetaker(w.DriftBackoff), state.WithNotetaker(w.Registration))
	return state.NewObjectStore[string, *v1.NodePool, Derived, Notes](from, g, opts...), w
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

// nodeClaimUsageOf is a NodeClaim's contribution to its NodePool's Usage, its nodeclaim.NodeClaimLimitUsage.
func nodeClaimUsageOf(_ string, o nodeclaim.Object) nodeclaim.LimitUsage {
	return nodeclaim.NodeClaimLimitUsage(o.Object)
}

// nodeClaimResourcesOf is a NodeClaim's contribution to its NodePool's Resources, its nodeclaim.NodeClaimStatusUsage.
func nodeClaimResourcesOf(_ string, o nodeclaim.Object) nodeclaim.LimitUsage {
	return nodeclaim.NodeClaimStatusUsage(o.Object)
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
	return state.OneIf(!nodeclaim.Deleted(nc) && nodeclaim.ConditionTrue(nc, v1.ConditionTypeDrifted))
}
