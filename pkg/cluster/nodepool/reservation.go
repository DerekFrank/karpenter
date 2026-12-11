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

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// ReservationTTL bounds how long what's held against a NodePool or a CapacityQuota for a NodeClaim holds when the
// NodeClaim never counts in its place, such as one whose caller dropped it, or whose create failed ambiguously.
const ReservationTTL = 2 * time.Minute

// Reservation is one node held against a static NodePool's node limit and replicas for the NodeClaim NodeClaimName,
// which a caller is about to create, until the NodePool's NodeClaims count that NodeClaim in its place. Release it if
// the NodeClaim won't be created.
type Reservation struct {
	NodeClaimName string
	*state.Hold
}

// Reservations are the Reservations one ReserveReplicas or ReserveReplacements granted.
type Reservations []Reservation

// Release releases every reservation.
func (r Reservations) Release() {
	for _, reservation := range r {
		reservation.Release()
	}
}

// nameSuffixLength is the length of the random suffix of a NodeClaim's name, as the API server's generateName gives it.
const nameSuffixLength = 5

// NodeClaimName returns a new name for a NodeClaim of the NodePool: <nodepool>-<5 random lowercase alphanumerics>, the
// shape the API server's generateName gives, so that what's held for a NodeClaim names it before it's created.
func NodeClaimName(nodePoolName string) string {
	return fmt.Sprintf("%s-%s", nodePoolName, utilrand.String(nameSuffixLength))
}

// oneActive is what's held for a NodeClaim about to be created against its NodePool's NodeClaims counts.
func oneActive(NodeClaimCounts, bool) NodeClaimCounts { return NodeClaimCounts{Active: 1} }

// Replicas is the handle of what's held against the NodePools' NodeClaims counts, their node limits and replicas, for
// NodeClaims about to be created: the static NodePools' replicas and their replacements. It's shared by static
// provisioning and disruption, so cluster.New claims Fields.NodeClaims and hands it to both.
type Replicas struct {
	held *state.Holds[string, string, *v1.NodePool, Derived, NodeClaimCounts]
}

// NewReplicas returns the handle of the NodePools' NodeClaims counts' holds, written through held, the holds of
// Fields.NodeClaims its writer claimed.
func NewReplicas(held *state.Holds[string, string, *v1.NodePool, Derived, NodeClaimCounts]) *Replicas {
	return &Replicas{held: held}
}

// reserveNodes holds one active node for each of up to wanted NodeClaims, each named anew (NodeClaimName), while the
// store holds the NodePool and admit accepts its fields with it held, under one hold of the store's lock, and returns a
// Reservation for each.
func (n *Replicas) reserveNodes(nodePoolName string, wanted int64, admit func(Derived) bool) Reservations {
	var names []string
	holds := n.held.ReserveEach(func(yield func(string) bool) {
		for range max(0, wanted) {
			names = append(names, NodeClaimName(nodePoolName))
			if !yield(names[len(names)-1]) {
				return
			}
		}
	}, []string{nodePoolName}, oneActive, ReservationTTL, nil, func(_ string, e Entry) bool {
		return e.Object != nil && admit(e.Derived)
	})
	reservations := make(Reservations, len(holds))
	for i, hold := range holds {
		reservations[i] = Reservation{NodeClaimName: names[i], Hold: hold}
	}
	return reservations
}

// ReserveReplicas reserves nodes for a static NodePool's NodeClaims a caller is about to create, each named anew, up to
// replicas less the NodePool's active nodes, held ones among them, and without its active and deleting nodes
// exceeding limit, and returns a Reservation for each. Each admit checks both bounds under the store's lock, and the
// reservations are granted under one hold of it, so a node another controller reserves meanwhile, such as a disruption
// replacement, counts against replicas however the two interleave.
func (n *Replicas) ReserveReplicas(nodePoolName string, replicas, limit int64) Reservations {
	return n.reserveNodes(nodePoolName, replicas, func(f Derived) bool {
		return int64(f.NodeClaims.Active) <= replicas && int64(f.NodeClaims.Active+f.NodeClaims.Deleting) <= limit
	})
}

// ReserveReplacements reserves up to wanted nodes to replace as many of a static NodePool's nodes, each named anew and
// staged while the node it replaces still counts, and returns a Reservation for each, and whether replicas refused
// one. Each admit checks, under the store's lock, that the NodePool's active and deleting nodes, held ones among them,
// don't exceed limit, and then that its active nodes, less the replacements granted, don't exceed replicas, so a
// replacement is never staged while a scale-down is due or another reserver's nodes already fill replicas. A
// replacement's own hold, and those granted before it, aren't counted against replicas, since each replaces a node that
// counts as active until it's marked.
func (n *Replicas) ReserveReplacements(nodePoolName string, replicas, limit, wanted int64) (Reservations, bool) {
	var granted int
	var overReplicas bool
	reservations := n.reserveNodes(nodePoolName, wanted, func(f Derived) bool {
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
	return reservations, overReplicas
}

// UsageReservations is the handle of what's held against the NodePools' Usage, their resource limits, for NodeClaims
// about to be created, for the provisioner, its one writer.
type UsageReservations struct {
	held *state.Holds[string, string, *v1.NodePool, Derived, nodeclaim.LimitUsage]
}

// NewUsageReservations returns the handle of the NodePools' Usage holds, written through held, the holds of
// Fields.Usage its writer claimed.
func NewUsageReservations(held *state.Holds[string, string, *v1.NodePool, Derived, nodeclaim.LimitUsage]) *UsageReservations {
	return &UsageReservations{held: held}
}

// ReserveResources holds value, the most a NodeClaim could launch with and one resources.Node, as the contribution of
// the NodeClaim nodeClaimName, which a caller is about to create, to its NodePool's Usage, without Usage exceeding a
// limit, and returns the hold, or nil if it doesn't fit or the store doesn't hold the NodePool. Once the NodeClaim
// counts its launched capacity, or is deleting, its own contribution replaces the hold in the commit that counts it.
// replacing names NodeClaims that count now and stop counting before the new one launches, such as the candidates a
// disruption command replaces, so what they count is credited. The caller Releases the hold if the create definitely
// failed, and otherwise leaves it to ReservationTTL.
func (n *UsageReservations) ReserveResources(nodeClaimName, nodePoolName string, limits, value corev1.ResourceList, replacing []string) *state.Hold {
	// A refused Reserve returns a nil hold.
	hold, _, _ := n.held.Reserve(nodeClaimName, []string{nodePoolName},
		func(nodeclaim.LimitUsage, bool) nodeclaim.LimitUsage { return nodeclaim.LimitUsage{Resources: value} },
		ReservationTTL, replacing, func(_ string, e Entry) bool {
			return e.Object != nil && holds.WithinLimits(limits, e.Derived.Usage.Resources)
		})
	return hold
}

// disrupting is what's held for a NodeClaim about to be disrupted against its NodePool's Disruption counts: one node,
// disrupting, as the NodeClaim counts once cluster state sees its deletion mark or its reboot.
func disrupting(Disruption, bool) Disruption { return Disruption{Nodes: 1, Disrupting: 1} }

// ReserveDisruption holds the NodeClaim nodeClaimName as one node disrupting in its NodePool's Disruption counts, for
// ttl, for a caller about to disrupt it: to mark it for deletion (Deletion.Reserve), or to write a reboot's Rebooting
// condition. It's the Deletion handle's, which holds Fields.Disruption. allows accepts the NodePool's entry with it counted, under the store's lock, so two decisions can't both
// spend a budget's last disruption; it's pure, cheap and never blocks, and sees the NodePool's object, nil if cluster
// state doesn't hold it. It returns the hold, or nil if allows refused or cluster state doesn't hold the NodeClaim.
//
// A NodeClaim that counts toward no budget (countsForDisruption), such as one that hasn't initialized, holds nothing
// and isn't admitted, nor is one that counts as disrupting already, nor one without a NodePool: each is granted an
// empty hold. Its own contribution says so under the store's lock (Disruption.Covers). Once the NodeClaim
// counts as disrupting, its own contribution replaces the hold in the commit that counts it. The caller Releases the
// hold if its write definitely failed, and otherwise leaves it to ttl.
func (d *Deletion) ReserveDisruption(nodeClaimName string, ttl time.Duration, allows func(Entry) bool) *state.Hold {
	e, ok := d.nodeClaims.Get(nodeClaimName)
	if !ok {
		return nil
	}
	nodePoolName := nodePoolOfNodeClaim(nodeClaimName, e)
	if nodePoolName == "" {
		return &state.Hold{}
	}
	// A refused Reserve returns a nil hold.
	hold, _, _ := d.disruption.Reserve(nodeClaimName, []string{nodePoolName}, disrupting, ttl, nil,
		func(_ string, e Entry) bool { return allows(e) })
	return hold
}

// Held returns what counts against the NodePool name's resource limits beyond what its NodeClaims count by their
// status.capacity: its Usage less its Usage without holds, which is the most each NodeClaim held for, or in flight,
// could launch with, less the resources.Node one that exists counts already. It drops the resources it holds none of.
//
// It reads the Usage twice, without holds and then with them, a moment apart, so a change between the reads, such as a
// hold reserved or a NodeClaim launching, can count in one and not the other, off by that change and never below
// nothing. Its reader plans around it, such as the scheduler's remaining resources, and admits against the Usage
// itself, under the store's lock (ReserveResources).
func Held(nodePools Reader, name string) corev1.ResourceList {
	unheld, _ := nodePools.Get(name, state.WithoutHolds())
	held, _ := nodePools.Get(name)
	return holds.Beyond(held.Derived.Usage.Resources, unheld.Derived.Usage.Resources)
}
