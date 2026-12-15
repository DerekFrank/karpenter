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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"github.com/awslabs/operatorpkg/state"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/permits"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// PermitTTL bounds how long a permit of a NodeClaim's replica or disruption lasts when the NodeClaim never counts in its
// place, such as one whose caller dropped it, or whose create failed ambiguously.
const PermitTTL = 2 * time.Minute

// ReplicaPermit is the permit of one node against a static NodePool's node limit and replicas for the NodeClaim
// NodeClaimName, which a caller is about to create, until the NodePool's NodeClaims count that NodeClaim in its place.
// Surrender it if the NodeClaim won't be created.
type ReplicaPermit struct {
	NodeClaimName string
	*state.Permit
}

// ReplicaPermits are the ReplicaPermits one RequestPermits or RequestReplacementPermits issued.
type ReplicaPermits []ReplicaPermit

// Surrender surrenders every permit.
func (r ReplicaPermits) Surrender() {
	for _, permit := range r {
		permit.Surrender()
	}
}

// nameSuffixLength is the length of the random suffix of a NodeClaim's name, as the API server's generateName gives it.
const nameSuffixLength = 5

// NodeClaimName returns a new name for a NodeClaim of the NodePool: <nodepool>-<5 random lowercase alphanumerics>, the
// shape the API server's generateName gives, so that a permit for a NodeClaim names it before it's created.
func NodeClaimName(nodePoolName string) string {
	return fmt.Sprintf("%s-%s", nodePoolName, utilrand.String(nameSuffixLength))
}

// oneActive is the permit of a NodeClaim about to be created against its NodePool's NodeClaims counts.
func oneActive(NodeClaimCounts, bool) NodeClaimCounts { return NodeClaimCounts{Active: 1} }

// Replicas is the handle of the permits against the NodePools' NodeClaims counts, their node limits and replicas, for
// NodeClaims about to be created: the static NodePools' replicas and their replacements. It's shared by static
// provisioning and disruption, so cluster.New makes it of Writers.NodeClaims and hands it to both.
type Replicas struct {
	clock  clock.Clock
	issuer *state.Issuer[string, string, *v1.NodePool, Derived, Notes, NodeClaimCounts]
}

// NewReplicas returns the handle of the permits against the NodePools' NodeClaims counts, issued through issuer,
// Writers.NodeClaims, each until PermitTTL from now on clk.
func NewReplicas(clk clock.Clock, issuer *state.Issuer[string, string, *v1.NodePool, Derived, Notes, NodeClaimCounts]) *Replicas {
	return &Replicas{clock: clk, issuer: issuer}
}

// issueNodes issues a permit of one active node for each of up to wanted NodeClaims, each named anew (NodeClaimName),
// while the store holds the NodePool and admit accepts its fields with it counted, under one acquisition of the store's lock,
// and returns a ReplicaPermit for each.
func (n *Replicas) issueNodes(nodePoolName string, wanted int64, admit func(Derived) bool) ReplicaPermits {
	var names []string
	issued := n.issuer.IssueEach(func(yield func(string) bool) {
		for range max(0, wanted) {
			names = append(names, NodeClaimName(nodePoolName))
			if !yield(names[len(names)-1]) {
				return
			}
		}
	}, []string{nodePoolName}, oneActive, nil, func(_ string, e Entry) bool {
		return e.Object != nil && admit(e.Derived)
	}, state.Until(n.clock.Now().Add(PermitTTL)))
	out := make(ReplicaPermits, len(issued))
	for i, permit := range issued {
		out[i] = ReplicaPermit{NodeClaimName: names[i], Permit: permit}
	}
	return out
}

// RequestPermits requests permits of nodes for a static NodePool's NodeClaims a caller is about to create, each named
// anew, up to replicas less the NodePool's active nodes, permitted ones among them, and without its active and
// deleting nodes exceeding limit, and returns a ReplicaPermit for each. Each admit checks both bounds under the
// store's lock, and the permits are issued under one acquisition of it, so a node another controller is permitted meanwhile,
// such as a disruption replacement, counts against replicas however the two interleave.
func (n *Replicas) RequestPermits(nodePoolName string, replicas, limit int64) ReplicaPermits {
	return n.issueNodes(nodePoolName, replicas, func(f Derived) bool {
		return int64(f.NodeClaims.Active) <= replicas && int64(f.NodeClaims.Active+f.NodeClaims.Deleting) <= limit
	})
}

// RequestReplacementPermits requests permits of up to wanted nodes to replace as many of a static NodePool's nodes,
// each named anew and staged while the node it replaces still counts, and returns a ReplicaPermit for each, and whether
// replicas refused one. Each admit checks, under the store's lock, that the NodePool's active and deleting nodes,
// permitted ones among them, don't exceed limit, and then that its active nodes, less the replacements issued, don't
// exceed replicas, so a replacement is never staged while a scale-down is due or another controller's permitted nodes
// already fill replicas. A replacement's own permit, and those issued before it, aren't counted against replicas, since
// each replaces a node that counts as active until it's marked.
func (n *Replicas) RequestReplacementPermits(nodePoolName string, replicas, limit, wanted int64) (ReplicaPermits, bool) {
	var granted int
	var overReplicas bool
	out := n.issueNodes(nodePoolName, wanted, func(f Derived) bool {
		if int64(f.NodeClaims.Active+f.NodeClaims.Deleting) > limit {
			return false
		}
		if int64(f.NodeClaims.Active-(granted+1)) > replicas {
			overReplicas = true
			return false
		}
		granted++
		return true
	})
	return out, overReplicas
}

// Usage is the handle of the permits against the NodePools' Usage, their resource limits, for NodeClaims about to be
// created, for the provisioner, its one writer.
type Usage struct {
	clock  clock.Clock
	issuer *state.Issuer[string, string, *v1.NodePool, Derived, Notes, nodeclaim.LimitUsage]
	// launchTimeout is the NodeClaim lifecycle's launch timeout, read at each use, which a permit lasts.
	launchTimeout func() time.Duration
}

// NewUsage returns the handle of the permits against the NodePools' Usage, issued through issuer, Writers.Usage, each
// until launchTimeout, the NodeClaim lifecycle's launch timeout, read at each use, from now on clk, the most a launch
// can take before the lifecycle gives up on it.
func NewUsage(clk clock.Clock, issuer *state.Issuer[string, string, *v1.NodePool, Derived, Notes, nodeclaim.LimitUsage], launchTimeout func() time.Duration) *Usage {
	return &Usage{clock: clk, issuer: issuer, launchTimeout: launchTimeout}
}

// RequestPermit requests a permit of value, the most a NodeClaim could launch with and one resources.Node, as the
// contribution of the NodeClaim nodeClaimName, which a caller is about to create, to its NodePool's Usage, without
// Usage exceeding a limit, and returns the permit, or nil if it doesn't fit or the store doesn't hold the NodePool.
// Once the NodeClaim counts its launched capacity, its own contribution replaces the permit in the commit that counts
// it; a NodeClaim that's deleting before it launches counts nothing, so its permit lingers until it goes or the launch timeout
// passes. replacing names NodeClaims that count now and stop counting before the new one launches, such as the
// candidates a disruption command replaces, so what they count is credited. The caller Surrenders the permit if the
// create definitely failed, and otherwise leaves it to the launch timeout, or to Hold once it's created.
func (n *Usage) RequestPermit(nodeClaimName, nodePoolName string, limits, value corev1.ResourceList, replacing []string) *state.Permit {
	// A refused Issue returns a nil permit.
	permit, _, _ := n.issuer.Issue(nodeClaimName, []string{nodePoolName},
		func(nodeclaim.LimitUsage, bool) nodeclaim.LimitUsage { return nodeclaim.LimitUsage{Resources: value} },
		replacing, func(_ string, e Entry) bool {
			return e.Object != nil && permits.WithinLimits(limits, e.Derived.Usage.Resources)
		}, state.Until(n.clock.Now().Add(n.launchTimeout())))
	return permit
}

// Hold issues a permit of value as the contribution of the NodeClaim nodeClaimName, which exists and hasn't launched,
// to its NodePool's Usage until until, the moment the NodeClaim lifecycle gives up on its launch, without the limits'
// admit: the NodeClaim exists, so it counts, within the limits or not. It replaces the NodeClaim's permit, if it had
// one, moving only its deadline when value is the same, and issues nothing for a NodeClaim that counts its launched
// capacity already, or a NodePool the store doesn't hold. It returns the permit, which a caller leaves to its deadline,
// or nil.
func (n *Usage) Hold(nodeClaimName, nodePoolName string, value corev1.ResourceList, until time.Time) *state.Permit {
	permit, _, _ := n.issuer.Issue(nodeClaimName, []string{nodePoolName},
		func(nodeclaim.LimitUsage, bool) nodeclaim.LimitUsage { return nodeclaim.LimitUsage{Resources: value} },
		nil, func(_ string, e Entry) bool { return e.Object != nil }, state.Until(until))
	return permit
}

// LaunchTimeout returns the NodeClaim lifecycle's launch timeout, which a permit lasts.
func (n *Usage) LaunchTimeout() time.Duration { return n.launchTimeout() }

// oneDisrupting returns the permit of a NodeClaim about to be disrupted against its NodePool's Disrupting count, whose
// contribution to the NodePool's Disruption is d: one node, as the NodeClaim counts once cluster state sees its deletion
// mark or its reboot, less the not Ready one it counts until then, which it stops counting once it's disrupting.
func oneDisrupting(d Disruption) func(Disrupting, bool) Disrupting {
	return func(Disrupting, bool) Disrupting { return Disrupting{N: 1, NotReady: -d.NotReady} }
}

// RequestDisruptionPermit requests a permit of the NodeClaim nodeClaimName as one node disrupting in its NodePool's
// Disrupting count, for ttl, or until it's surrendered for a ttl of 0, for a caller about to disrupt it: to mark it for deletion
// (Deletion.RequestDeletionPermit), or to write a reboot's Rebooting condition. It's the Deletion handle's, which
// issues through Writers.Disrupting. allows accepts the NodePool's entry with it counted, under the store's lock, so
// two decisions can't both spend a budget's last disruption; it's pure, cheap and never blocks, and sees the NodePool's
// object, nil if cluster state doesn't hold it. It returns the permit, or nil if allows refused or cluster state
// doesn't hold the NodeClaim.
//
// A NodeClaim that counts toward no budget (countsForDisruption), such as one that hasn't initialized, needs no permit
// and isn't admitted, nor one without a NodePool: each is issued an empty permit, from the NodeClaim's entry as it's
// read, since a NodeClaim that counts toward no budget would contribute nothing to replace a permit with. Nor is one
// that counts as disrupting already, whose own contribution says so under the store's lock. Once the NodeClaim counts
// as disrupting, its own contribution replaces the permit in the commit that counts it; one that stops counting toward
// its budget first, such as one whose instance terminates, keeps the permit until it goes or ttl passes. The caller
// Surrenders the permit if its write definitely failed, and otherwise leaves it to ttl.
func (d *Deletion) RequestDisruptionPermit(nodeClaimName string, ttl time.Duration, allows func(Entry) bool) *state.Permit {
	e, ok := d.nodeClaims.Get(nodeClaimName)
	if !ok {
		return nil
	}
	nodePoolName := nodePoolOfNodeClaim(nodeClaimName, e)
	if nodePoolName == "" || !countsForDisruption(e.Object) {
		return &state.Permit{}
	}
	// A refused Issue returns a nil permit.
	// The NodeClaim's not Ready count is read with it, a moment before the Issue: a Node whose readiness changes between
	// the two, or while the permit lasts, counts once more or once less toward the budget until its disruption counts.
	permit, _, _ := d.disruption.Issue(nodeClaimName, []string{nodePoolName}, oneDisrupting(nodeClaimDisruptionOf(nodeClaimName, e)), nil,
		func(_ string, e Entry) bool { return allows(e) }, permits.For(d.clock, ttl)...)
	return permit
}

// Permitted returns what counts against the NodePool name's resource limits beyond what its NodeClaims count by their
// status.capacity: its Usage less its Resources, which is the most each NodeClaim permitted, or in flight, could launch
// with, less the resources.Node one that exists counts already. It drops the resources no permit counts. It reads both
// from one entry, so they agree.
func Permitted(nodePools Reader, name string) corev1.ResourceList {
	e, _ := nodePools.Get(name)
	return permits.Beyond(e.Derived.Usage.Resources, e.Derived.Resources.Resources)
}
