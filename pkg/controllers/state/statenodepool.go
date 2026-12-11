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

package state

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// ReservationTTL bounds how long NodePoolState counts a write of its own that the cache hasn't shown, such as a
// NodeClaim created and deleted before the cache saw it, or a create that failed ambiguously.
const ReservationTTL = 2 * time.Minute

// NodePoolState admits a static NodePool's NodeClaims against its replicas and node limit. It counts the NodePool's
// NodeClaims from the informer cache, through the NodePool index, and keeps a ledger of the writes the cache hasn't
// shown yet: NodeClaims admitted or created but not listed, and NodeClaims deleted or disrupted but listed as active.
type NodePoolState struct {
	kubeClient client.Reader
	clock      clock.Clock

	mu    sync.Mutex
	pools map[string]*nodePool
}

// nodePool is a NodePool's ledger. Each entry ends once the cache shows its write, or the NodeClaim is gone, or at its
// TTL.
type nodePool struct {
	mu           sync.Mutex
	clock        clock.Clock
	reservations map[*Reservation]struct{}
	leaving      map[string]time.Time // NodeClaim name -> expiry
}

// Reservation holds one node against a NodePool for a NodeClaim a controller is about to create. Bind it to the
// created NodeClaim, which it then counts until the cache lists it, or Release it if nothing was created. A nil
// Reservation does nothing.
type Reservation struct {
	pool      *nodePool
	nodeClaim string
	bound     bool
	expires   time.Time
}

// Reservations are the reservations one call granted.
type Reservations []*Reservation

func NewNodePoolState(kubeClient client.Reader, clk clock.Clock) *NodePoolState {
	n := &NodePoolState{kubeClient: kubeClient, clock: clk}
	n.Reset()
	return n
}

// Reset forgets every NodePool's ledger.
func (n *NodePoolState) Reset() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pools = map[string]*nodePool{}
}

// NodeClaims lists the NodePool's NodeClaims, split into active ones and the rest, which are deleting or being
// disrupted. Both count against the NodePool's node limit until they're gone.
func (n *NodePoolState) NodeClaims(ctx context.Context, nodePoolName string) (active, leaving []*v1.NodeClaim, err error) {
	p := n.pool(nodePoolName)
	p.mu.Lock()
	defer p.mu.Unlock()
	return n.list(ctx, nodePoolName, p)
}

// GetNodeCount returns the NodePool's active and leaving NodeClaims, and its in-flight creates.
func (n *NodePoolState) GetNodeCount(ctx context.Context, nodePoolName string) (active, leaving, inFlight int, err error) {
	p := n.pool(nodePoolName)
	p.mu.Lock()
	defer p.mu.Unlock()
	a, l, err := n.list(ctx, nodePoolName, p, client.UnsafeDisableDeepCopy)
	return len(a), len(l), len(p.reservations), err
}

// ReserveNodeCount reserves up to wanted nodes without the NodePool's active, leaving and in-flight nodes exceeding
// limit.
func (n *NodePoolState) ReserveNodeCount(ctx context.Context, nodePoolName string, limit, wanted int64) (Reservations, error) {
	return n.reserve(ctx, nodePoolName, wanted, func(active, leaving, inFlight int64) bool {
		return active+leaving+inFlight <= limit
	})
}

// ReserveReplicas reserves nodes up to replicas less the NodePool's active and in-flight nodes, without its active,
// leaving and in-flight nodes exceeding limit. A node another controller is creating, such as a disruption
// replacement, counts against replicas.
func (n *NodePoolState) ReserveReplicas(ctx context.Context, nodePoolName string, replicas, limit int64) (Reservations, error) {
	return n.reserve(ctx, nodePoolName, replicas, func(active, leaving, inFlight int64) bool {
		return active+inFlight <= replicas && active+leaving+inFlight <= limit
	})
}

// MarkLeaving counts the NodeClaim as leaving until the cache shows it deleting or disrupted, after a controller
// deleted it or set its DisruptionReason.
func (n *NodePoolState) MarkLeaving(nodePoolName, nodeClaimName string) {
	p := n.pool(nodePoolName)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaving[nodeClaimName] = p.clock.Now().Add(ReservationTTL)
}

// UnmarkLeaving stops counting the NodeClaim as leaving, after a controller cleared its DisruptionReason.
func (n *NodePoolState) UnmarkLeaving(nodePoolName, nodeClaimName string) {
	p := n.pool(nodePoolName)
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.leaving, nodeClaimName)
}

// reserve grants reservations one at a time while admit accepts the counts with the reservation held, all under the
// NodePool's lock.
func (n *NodePoolState) reserve(ctx context.Context, nodePoolName string, wanted int64, admit func(active, leaving, inFlight int64) bool) (Reservations, error) {
	p := n.pool(nodePoolName)
	p.mu.Lock()
	defer p.mu.Unlock()
	active, leaving, err := n.list(ctx, nodePoolName, p, client.UnsafeDisableDeepCopy)
	if err != nil {
		return nil, err
	}
	var reservations Reservations
	for range max(0, wanted) {
		if !admit(int64(len(active)), int64(len(leaving)), int64(len(p.reservations)+1)) {
			break
		}
		r := &Reservation{pool: p, expires: p.clock.Now().Add(ReservationTTL)}
		p.reservations[r] = struct{}{}
		reservations = append(reservations, r)
	}
	return reservations, nil
}

// list lists the NodePool's NodeClaims from the cache, ends the ledger entries the cache has caught up with, and
// classifies each NodeClaim with the ledger. The caller holds the NodePool's lock.
func (n *NodePoolState) list(ctx context.Context, nodePoolName string, p *nodePool, opts ...client.ListOption) (active, leaving []*v1.NodeClaim, err error) {
	list := &v1.NodeClaimList{}
	if err := n.kubeClient.List(ctx, list, append(opts, nodeclaimutils.ForNodePoolIndex(nodePoolName))...); err != nil {
		return nil, nil, serrors.Wrap(fmt.Errorf("listing nodeclaims, %w", err), "NodePool", klog.KRef("", nodePoolName))
	}
	listed := make(map[string]bool, len(list.Items)) // NodeClaim name -> leaving, as the cache shows it
	for i := range list.Items {
		listed[list.Items[i].Name] = isLeaving(&list.Items[i])
	}
	now := p.clock.Now()
	for r := range p.reservations {
		if _, ok := listed[r.nodeClaim]; (r.bound && ok) || !now.Before(r.expires) {
			delete(p.reservations, r)
		}
	}
	for name, expires := range p.leaving {
		if l, ok := listed[name]; !ok || l || !now.Before(expires) {
			delete(p.leaving, name)
		}
	}
	for i := range list.Items {
		if _, marked := p.leaving[list.Items[i].Name]; marked || listed[list.Items[i].Name] {
			leaving = append(leaving, &list.Items[i])
		} else {
			active = append(active, &list.Items[i])
		}
	}
	return active, leaving, nil
}

func (n *NodePoolState) pool(nodePoolName string) *nodePool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.pools[nodePoolName]; !ok {
		n.pools[nodePoolName] = &nodePool{clock: n.clock, reservations: map[*Reservation]struct{}{}, leaving: map[string]time.Time{}}
	}
	return n.pools[nodePoolName]
}

// Bind hands the reservation to the NodeClaim created for it, which it counts until the cache lists that NodeClaim or
// ReservationTTL passes. An empty name, for a create that may have committed under a name the caller doesn't know,
// holds the reservation until ReservationTTL.
func (r *Reservation) Bind(nodeClaimName string) {
	if r == nil {
		return
	}
	r.pool.mu.Lock()
	defer r.pool.mu.Unlock()
	if _, ok := r.pool.reservations[r]; ok && !r.bound {
		r.nodeClaim, r.bound, r.expires = nodeClaimName, true, r.pool.clock.Now().Add(ReservationTTL)
	}
}

// Release ends the reservation, unless it's bound.
func (r *Reservation) Release() {
	if r == nil {
		return
	}
	r.pool.mu.Lock()
	defer r.pool.mu.Unlock()
	if !r.bound {
		delete(r.pool.reservations, r)
	}
}

func (r Reservations) Release() {
	for _, reservation := range r {
		reservation.Release()
	}
}

// isLeaving returns whether a NodeClaim is deleting or being disrupted. A NodeClaim rebooting in place stays active,
// although repair sets its DisruptionReason.
func isLeaving(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() ||
		(conditionTrue(nodeClaim, v1.ConditionTypeDisruptionReason) && !conditionTrue(nodeClaim, v1.ConditionTypeRebooting))
}

// conditionTrue reads a condition without StatusConditions(), which may mutate an object shared with the informer cache.
func conditionTrue(nodeClaim *v1.NodeClaim, conditionType string) bool {
	for i := range nodeClaim.Status.Conditions {
		if nodeClaim.Status.Conditions[i].Type == conditionType {
			return nodeClaim.Status.Conditions[i].IsTrue()
		}
	}
	return false
}
