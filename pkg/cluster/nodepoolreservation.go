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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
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
func oneActive(nodeClaimCount, bool) nodeClaimCount { return nodeClaimCount{active: 1} }

// reserveNodes holds one active node for each of up to wanted NodeClaims, each named anew (NodeClaimName), while admit
// accepts the NodePool's fields with it held, under one hold of the store's lock, and returns a Reservation for each.
func (n *NodePools) reserveNodes(nodePoolName string, wanted int64, admit func(NodePoolFields) bool) Reservations {
	var names []string
	holds := n.counts.ReserveEach(func(yield func(string) bool) {
		for range max(0, wanted) {
			names = append(names, NodeClaimName(nodePoolName))
			if !yield(names[len(names)-1]) {
				return
			}
		}
	}, []string{nodePoolName}, oneActive, ReservationTTL, nil, func(_ string, e NodePoolEntry) bool { return admit(e.Derived) })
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
func (n *NodePools) ReserveReplicas(nodePoolName string, replicas, limit int64) Reservations {
	return n.reserveNodes(nodePoolName, replicas, func(f NodePoolFields) bool {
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
func (n *NodePools) ReserveReplacements(nodePoolName string, replicas, limit, wanted int64) (Reservations, bool) {
	var granted int
	var overReplicas bool
	reservations := n.reserveNodes(nodePoolName, wanted, func(f NodePoolFields) bool {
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

// ReserveResources holds value, the most a NodeClaim could launch with and one resources.Node, as the contribution of
// the NodeClaim nodeClaimName, which a caller is about to create, to its NodePool's Usage, without Usage exceeding a
// limit, and returns the hold, or nil if it doesn't fit. Once the NodeClaim counts a capacity, the largest it could
// launch with or its launched capacity (launchCapacity), or is deleting, its own contribution replaces the hold in the
// commit that counts it. replacing names NodeClaims that count
// now and stop counting before the new one launches, such as the candidates a disruption command replaces, so what
// they count is credited. The caller Releases the hold if the create definitely failed, and otherwise leaves it to
// ReservationTTL.
func (n *NodePools) ReserveResources(nodeClaimName, nodePoolName string, limits, value corev1.ResourceList, replacing []string) *state.Hold {
	// A refused Reserve returns a nil hold.
	hold, _, _ := n.usage.Reserve(nodeClaimName, []string{nodePoolName},
		func(nodeClaimUsage, bool) nodeClaimUsage { return nodeClaimUsage{usage: resources.Resources(value)} },
		ReservationTTL, replacing, func(_ string, e NodePoolEntry) bool { return withinLimits(limits, e.Derived.Usage) })
	return hold
}

// disrupting is what's held for a NodeClaim about to be disrupted against its NodePool's Disruption counts: one node,
// disrupting, as the NodeClaim counts once cluster state sees its deletion mark or its reboot.
func disrupting(nodeClaimDisruptionCount, bool) nodeClaimDisruptionCount {
	return nodeClaimDisruptionCount{nodes: 1, disrupting: 1}
}

// ReserveDisruption holds the NodeClaim nodeClaimName as one node disrupting in its NodePool's Disruption counts, for
// ttl, for a caller about to disrupt it: to mark it for deletion (Deletion.Reserve), or to write a reboot's Rebooting
// condition. allows accepts the NodePool's entry with it counted, under the store's lock, so two decisions can't both
// spend a budget's last disruption; it's pure, cheap and never blocks, and sees the NodePool's object, nil if cluster
// state doesn't hold it. It returns the hold, or nil if allows refused or cluster state doesn't hold the NodeClaim.
//
// A NodeClaim that counts toward no budget (countsForDisruption), such as one that hasn't initialized, holds nothing
// and isn't admitted, nor is one that counts as disrupting already, nor one without a NodePool: each is granted an
// empty hold. Its own contribution says so under the store's lock (nodeClaimDisruptionCount.Covers). Once the NodeClaim
// counts as disrupting, its own contribution replaces the hold in the commit that counts it. The caller Releases the
// hold if its write definitely failed, and otherwise leaves it to ttl.
func (n *NodePools) ReserveDisruption(nodeClaimName string, ttl time.Duration, allows func(NodePoolEntry) bool) *state.Hold {
	e, ok := n.nodeClaims.Get(nodeClaimName, client.UnsafeDisableDeepCopy)
	if !ok {
		return nil
	}
	nodePoolName := nodePoolOfNodeClaim(nodeClaimName, e)
	if nodePoolName == "" {
		return &state.Hold{}
	}
	// A refused Reserve returns a nil hold.
	hold, _, _ := n.disruption.Reserve(nodeClaimName, []string{nodePoolName}, disrupting, ttl, nil,
		func(_ string, e NodePoolEntry) bool { return allows(e) })
	return hold
}

// Held returns what counts against the NodePool's resource limits beyond what its NodeClaims count by their
// status.capacity: its Usage less its StatusUsage, which is the most each NodeClaim held for, or in flight, could
// launch with, less the resources.Node one that exists counts already. It drops the resources it holds none of.
func Held(f NodePoolFields) corev1.ResourceList {
	return heldBeyond(f.Usage, f.StatusUsage)
}

// heldBeyond returns what a field counts with holds beyond what it counts without, dropping each resource it holds
// none of, or less of, where a hold is held on another key than its source's own contribution.
func heldBeyond(with, without corev1.ResourceList) corev1.ResourceList {
	held := resources.Subtract(with, without)
	for name, q := range held {
		if q.Sign() <= 0 {
			delete(held, name)
		}
	}
	return held
}

// withinLimits returns whether used, which counts what's held, is within every limit.
func withinLimits(limits, used corev1.ResourceList) bool {
	for name, limit := range limits {
		if q := used[name]; q.Cmp(limit) > 0 {
			return false
		}
	}
	return true
}
