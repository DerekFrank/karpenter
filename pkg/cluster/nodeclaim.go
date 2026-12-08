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
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// NodeClaimDerived are the fields derived about a NodeClaim from other stores. A managed node reads only its
// NodeClaim's entry.
type NodeClaimDerived struct {
	// Linked is the NodeClaim's node's Node and what that Node's entry carries, contributed by the Node store keyed by
	// each tracked Node's owner reference. A pod event writes the Node's entry, then this one. It's the zero LinkedNode
	// while the NodeClaim is in flight, before registration sets the owner reference, and once the Node is gone.
	Linked LinkedNode
	// Cost is what the NodeClaim costs per hour: the price the NodeClaimPriceProvider gives for the NodeClaim alone, or
	// its offering's price, from its own PricedInstanceType and PriceOverlays, with the NodeOverlays its own labels meet
	// applied: those carry its NodePool's name and template labels from its creation, so a NodePool's labels changed
	// since don't reprice it. It's 0 for a NodeClaim without every costLabel, one the provider doesn't price alone
	// whose NodeClass's instance types aren't published, with its NodeOverlays evaluated, for its current generation,
	// or one nothing prices. Derived from the NodeClaim's own entry (deriveCost).
	Cost float64
	// InstanceTypes are the instance types the NodeClaim could launch as while it's in flight
	// (launchOptionsInputs.options) that the instance type store holds, each its LaunchOption, contributed by the
	// instance type store to the NodeClaims whose launch options contain it (deriveInstanceTypes). Its contributions to
	// its NodePool's and quotas' limits read them (launchCapacity). It's empty once the NodeClaim has launched capacity.
	InstanceTypes state.Map[InstanceTypeKey, LaunchOption] // bounded: launch options
	// LaunchCapacity is the largest capacity the NodeClaim could launch with while it's in flight, from its own
	// InstanceTypes, labels and requirements (launchInputs.capacity), nil until its InstanceTypes hold every one of its
	// launch options, derived once per change of those (deriveLaunchCapacity). Its contributions to its NodePool's and
	// quotas' usage read it until it has launched capacity (launchCapacity).
	LaunchCapacity resources.Resources // bounded: resource names
	// PricedInstanceType is the instance type the NodeClaim is priced as (pricedOfferingOf), as the provider reported
	// it, contributed by the instance type store (deriveInstanceTypes), and nil while it isn't published. Its Cost reads
	// its offering from it.
	PricedInstanceType SharedInstanceType
	// PriceOverlays are the price adjustments of the NodeOverlays pricing each offering of PricedInstanceType in the
	// NodeClaim's zone and capacity type, by offering, contributed by the offering store for an offering an overlay
	// prices (deriveInstanceTypes). Its Cost reads its offering's.
	PriceOverlays state.Map[OfferingKey, PriceOverlays] // bounded: an instance type's reservations in a zone
	// NodeClassEvaluated is whether the NodeClaim's NodeClass has its instance types published for its current
	// generation and, with the NodeOverlay feature gate, its NodeOverlays evaluated at it (InstanceTypes.evaluated),
	// contributed by the NodeClass stores (deriveInstanceTypes). Its Cost waits on it.
	NodeClassEvaluated bool
	// Deleting is whether the NodeClaim is being deleted or its instance is terminating (deleted), derived from its own
	// object, or the disruption queue holds its node marked for deletion, a hold on this field (Deletion) that the
	// first covers. It's held, so read it only through ViewOfNodeClaim(e).Deleting, which combines it with deleted, so a
	// reader never sees the one commit before the self-Derive catches up with the object.
	Deleting bool
	// Nominations counts the pending pods a recent scheduling pass placed on the node, each one the pod Sets for
	// NominationWindow (Nomination), a held-only field nothing else sets. Read it through Nominated.
	Nominations int
}

// LinkedNode is the tracked Node whose owner reference names a NodeClaim, and the usage on that Node's entry. The
// repair policies the Node's conditions match stay on the Node's entry (node.Derived.RepairPolicyMatches): a reader of
// them Gets the Node this names from the Node store.
type LinkedNode struct {
	// Node is the Node, or nil for none. It's the Node store's object, read-only.
	Node *corev1.Node
	// Usage is the usage on Node's entry: the pods bound to it (requests, limits, host ports, volumes, DaemonSet usage,
	// pod counts) and its CSINode's drivers. It's empty while Node is nil.
	Usage node.Usage
	// Requirements are the Node's labels as requirements, from its entry. They're empty while Node is nil.
	Requirements scheduling.SharedRequirements
	// DaemonOverhead is the Node's daemon overhead, from its entry. It's nil while Node is nil.
	DaemonOverhead *node.DaemonOverhead
}

// NodeClaimIntent is what Karpenter decided about a NodeClaim's node. It drops with the NodeClaim.
type NodeClaimIntent struct {
}

// NodeClaimEntry is a NodeClaim's entry, a managed node's: the NodeClaim, the Node it links with that Node's usage, and
// the intent kept about the node. ViewOfNodeClaim reads its facts; Registered, InFlight, Deleting and Nominated read
// what only a managed node has, and NodeClaims.HasBufferPods the buffer pods on it.
type NodeClaimEntry = state.Entry[*v1.NodeClaim, NodeClaimDerived, NodeClaimIntent]

type nodeClaimStore = state.Store[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent]

// NodeClaimIndex is an Index of the NodeClaims by values of type V, such as NodeClaimsByProviderID.
type NodeClaimIndex[V comparable] = state.Index[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent, V]

// NodeClaims are the NodeClaims of the cloud provider's node classes, by name: an object store over the newest version
// of each NodeClaim, and the store of managed nodes, launched or in flight. The NodeClaim is the source of truth for
// Karpenter's view of the nodes it manages, so the intent about a node lives on its NodeClaim's entry and drops with
// it. Disruption, static provisioning, limits and nominations read only this store.
//
// It's the one object store with a filter: a NodeClaim of another provider's node class is no node of Karpenter's, and
// every reader, a Derive's key, a List, a Get and a controller's source, would otherwise have to leave it out.
type NodeClaims struct {
	state.Reader[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent]
	store *nodeClaimStore
	// byProviderID is NodeClaimsByProviderID, and byNodePool indexes the NodeClaims by their NodePool label.
	byProviderID *NodeClaimIndex[string]
	byNodePool   *NodeClaimIndex[string]
	// byUID indexes the NodeClaims by UID, which a tracked Node's owner reference resolves to (deriveNodes).
	byUID *NodeClaimIndex[types.UID]
	// bufferPods are the buffer pod counts of the provisioner's last scheduling pass, by NodeClaim name, which the
	// BufferPods handle feeds and HasBufferPods reads.
	bufferPods *state.Store[string, BufferPodCount, struct{}, struct{}]
	// deleting is the self-Derive of Derived.Deleting, which holds the deletion marks, and nominations the Derive of
	// Derived.Nominations from the pods, which holds the nominations.
	deleting    *deletingDerivation
	nominations *nominationDerivation
	// disruptionInputs is DisruptionInputs.
	disruptionInputs *state.Tile[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent, disruptionInputs]
	// objects is the Tile of each NodeClaim's entry that is the NodeClaim, for a DeriveFrom that reads it alone.
	objects *state.Tile[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent, nodeClaimObject]
}

type nominationDerivation = state.Derivation[types.NamespacedName, string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent, state.Count]

// deriveNominations derives Derived.Nominations from the pods, a held-only field only Set moves: a pod's own
// contribution is to no NodeClaim, since a nomination holds until its TTL and is never covered, and what it Sets is
// keyed by the NodeClaim the scheduling pass placed the pod on, an in-flight one among them, which no key from the pod
// could find. The pod is the source, so a pod that goes, or is recreated, ends its nomination.
func (n *NodeClaims) deriveNominations(pods *pod.Store) {
	n.nominations = state.Derive(pods.Reader, n.store, func(types.NamespacedName, pod.Entry) string { return "" },
		func(types.NamespacedName, pod.Entry) state.Count { return 0 },
		func(f *NodeClaimDerived) *int { return &f.Nominations }, state.FromObject())
}

type deletingDerivation = state.Derivation[string, string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent, state.Value[bool]]

func newNodeClaims(clk clock.Clock, from state.Newest, managed []schema.GroupKind) *NodeClaims {
	store := state.NewObjectStore[string, *v1.NodeClaim, NodeClaimDerived, NodeClaimIntent](from, state.WithClock(clk),
		state.WithFilter(func(nodeClaim *v1.NodeClaim) bool {
			return nodeClaim.Spec.NodeClassRef != nil && slices.Contains(managed, nodeClaim.Spec.NodeClassRef.GroupKind())
		}))
	// The indexes read only the object, so a Derive's write of a NodeClaim's Derived, such as each of its launch options'
	// LaunchOption, indexes nothing.
	objects := state.ObjectTile(store.Reader)
	return &NodeClaims{
		Reader: store.Reader,
		store:  store,
		deleting: state.Derive(store.Reader, store, func(name string, _ NodeClaimEntry) string { return name },
			func(_ string, e NodeClaimEntry) state.Value[bool] { return state.Value[bool]{V: deleted(e.Object)} },
			func(f *NodeClaimDerived) *bool { return &f.Deleting }, state.FromObject(),
			state.OnExpire(intent.CountHoldExpiry(metrics.NodeClaimClaimStore))),
		byProviderID: state.NewIndexFrom(store, objects, func(_ string, o state.Object[*v1.NodeClaim]) []string {
			return lo.Ternary(o.Object.Status.ProviderID != "", []string{o.Object.Status.ProviderID}, nil)
		}),
		byUID: state.NewIndexFrom(store, objects, func(_ string, o state.Object[*v1.NodeClaim]) []types.UID {
			return lo.Ternary(o.Object.UID != "", []types.UID{o.Object.UID}, nil)
		}),
		byNodePool: state.NewIndexFrom(store, objects, func(_ string, o state.Object[*v1.NodeClaim]) []string {
			return lo.Ternary(o.Object.Labels[v1.NodePoolLabelKey] != "", []string{o.Object.Labels[v1.NodePoolLabelKey]}, nil)
		}),
		bufferPods:       state.NewStore[string, BufferPodCount, struct{}, struct{}](),
		disruptionInputs: state.TileOf(store.Reader, disruptionInputsOf),
		objects:          objects,
	}
}

// deriveNodes carries each tracked Node and its usage to the Linked field of the entry of the NodeClaim its
// owner reference names, by its UID (linkedNodeKey). It reads the Node's whole entry, so a pod bound to the Node
// changes the NodeClaim's entry too, and its selector resolves through the NodeClaims' UIDs, so a NodeClaim that
// appears, or is recreated under the name, is joined in its own write.
func (n *NodeClaims) deriveNodes(nodes *node.Store) {
	state.Derive(nodes.Reader, n.store, n.linkedNodeKey, linkedNodeOf, linkedField)
}

// Launched returns whether the NodeClaim has a providerID: its instance exists.
func Launched(e NodeClaimEntry) bool { return e.Object != nil && e.Object.Status.ProviderID != "" }

// Registered returns whether the managed node's Node is linked and carries the registered label.
func Registered(e NodeClaimEntry) bool { return registered(e.Object, e.Derived.Linked.Node) }

// InFlight returns whether the managed node has no Node yet: it's launching, or its Node is registering.
func InFlight(e NodeClaimEntry) bool { return e.Derived.Linked.Node == nil }

// Nominated returns whether the managed node was the target of a pending pod in a recent scheduling pass, within
// NominationWindow.
func Nominated(e NodeClaimEntry) bool { return e.Derived.Nominations > 0 }

// HasBufferPods returns whether the provisioner's last scheduling pass placed a virtual buffer pod on the managed node
// of e, the NodeClaim's entry.
func (n *NodeClaims) HasBufferPods(e NodeClaimEntry) bool { return n.BufferPodCount(e) > 0 }

// BufferPodCount returns how many virtual buffer pods the provisioner's last scheduling pass placed on the managed node
// of e, the NodeClaim's entry: a count recorded for another NodeClaim of the same name, by UID, doesn't count.
func (n *NodeClaims) BufferPodCount(e NodeClaimEntry) int {
	if e.Object == nil {
		return 0
	}
	b, ok := n.bufferPods.Get(e.Object.Name)
	if !ok || b.Object.UID != e.Object.UID {
		return 0
	}
	return b.Object.Count
}

// linkedNodeKey is the NodeClaim a tracked Node links to: the one whose UID its owner reference names. A Node
// whose owner reference names another UID, such as one left from an earlier NodeClaim of the same name, links to
// nothing.
func (n *NodeClaims) linkedNodeKey(_ string, e node.Entry) state.GenericSelector[string] {
	if !node.Tracked(e.Object) {
		return nil
	}
	owner, ok := node.OwnerReference(e.Object)
	if !ok {
		return nil
	}
	return state.Containing(n.byUID, owner.UID)
}

// linkedNodeOf is a tracked Node's contribution to the NodeClaim its owner reference names: the Node and its usage. A
// NodeClaim has one such Node, as a Value needs; were two to name it, the last to change would be its Node, and the
// first to leave would zero it.
func linkedNodeOf(_ string, e node.Entry) state.Value[LinkedNode] {
	return state.Value[LinkedNode]{V: LinkedNode{Node: e.Object, Usage: e.Derived.Usage, Requirements: e.Derived.Requirements,
		DaemonOverhead: e.Derived.DaemonOverhead}}
}

func linkedField(f *NodeClaimDerived) *LinkedNode { return &f.Linked }

// Equal reports whether both are the same Node entry's: a Node entry's fields never change once stored, so the same
// Node and the same usage maps are the same fields; equal fields in new maps compare unequal, which costs a write. It's
// the Value's comparison on every change of a Node's entry, so it compares by reference rather than reflection.
func (n LinkedNode) Equal(o LinkedNode) bool {
	return n.Node == o.Node && sameUsage(n.Usage, o.Usage) && n.Requirements.Same(o.Requirements) &&
		n.DaemonOverhead == o.DaemonOverhead
}

// sameUsage returns whether a and b are the same usage: equal counts, and the same maps and slices.
func sameUsage(a, b node.Usage) bool {
	return a.Pods == b.Pods && a.Terminating == b.Terminating && a.DoNotDisrupt == b.DoNotDisrupt &&
		a.DisruptionCost == b.DisruptionCost && a.HostPorts == b.HostPorts &&
		same(a.Requests, b.Requests) && same(a.Limits, b.Limits) && same(a.DaemonSetRequests, b.DaemonSetRequests) &&
		same(a.DaemonSetLimits, b.DaemonSetLimits) && same(a.Volumes, b.Volumes) && same(a.AntiAffinityPods, b.AntiAffinityPods) &&
		len(a.CSIDrivers) == len(b.CSIDrivers) && same(a.CSIDrivers, b.CSIDrivers)
}

// same returns whether two maps or two slices are the same one, by reference.
func same(a, b any) bool { return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() }

// deleted returns whether the NodeClaim is being deleted or its instance is terminating: the NodeClaim's own part of
// NodeView.Deleting, which a FromObject Derive, reading neither the deletion mark nor the linked Node, reads alone.
func deleted(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() || conditionTrue(nodeClaim, v1.ConditionTypeInstanceTerminating)
}

func rebooting(nodeClaim *v1.NodeClaim) bool {
	return conditionTrue(nodeClaim, v1.ConditionTypeRebooting)
}

// conditionTrue returns whether the NodeClaim's condition is true. It reads the conditions without
// StatusConditions, which sets the NodeClaim's missing conditions Unknown, so that it never writes the NodeClaim that
// cluster state shares.
func conditionTrue(nodeClaim *v1.NodeClaim, conditionType string) bool {
	for i := range nodeClaim.Status.Conditions {
		if nodeClaim.Status.Conditions[i].Type == conditionType {
			return nodeClaim.Status.Conditions[i].Status == metav1.ConditionTrue
		}
	}
	return false
}

// Deletion is the handle of the deletion marks on NodeClaims' nodes, which the disruption queue holds while a command
// disrupts the nodes. A mark is a hold on the NodeClaim's Derived.Deleting, covered once the NodeClaim is being deleted or
// its instance is terminating, and taken only with a hold of the node's disruption against its NodePool's disruption
// budget (DisruptionHold).
type Deletion struct {
	nodeClaims *NodeClaims
	nodePools  *NodePools
	clock      clock.Clock
}

func newDeletion(clk clock.Clock, n *NodeClaims, nodePools *NodePools) *Deletion {
	return &Deletion{nodeClaims: n, nodePools: nodePools, clock: clk}
}

// DisruptionHold is what's held for one node a disruption command disrupts: its disruption against its NodePool's
// disruption budget, from Reserve, and then its deletion mark, from Mark. Release ends both.
type DisruptionHold struct {
	deletion      *Deletion
	nodeClaimName string
	ttl           time.Duration
	budget        *state.Hold
	mark          *state.Hold
}

// Reserve holds the NodeClaim's node as one disrupting in its NodePool's Disruption counts while allows accepts the
// NodePool's entry with it counted, as NodePools.ReserveDisruption does, for ttl, for a command about to disrupt the
// node, which Marks it once its replacements launch. It returns false, holding nothing, if allows refused or cluster
// state doesn't hold the NodeClaim.
func (d *Deletion) Reserve(nodeClaimName string, ttl time.Duration, allows func(NodePoolEntry) bool) (*DisruptionHold, bool) {
	budget := d.nodePools.ReserveDisruption(nodeClaimName, ttl, allows)
	if budget == nil {
		return nil, false
	}
	return &DisruptionHold{deletion: d, nodeClaimName: nodeClaimName, ttl: ttl, budget: budget}, true
}

// Mark marks the node for deletion, for the hold's ttl from now, so it reads as Deleting and its pods as reschedulable.
// It refuses one cluster state no longer holds, and, with refuseNominated, a node nominated for a pending pod, under the
// NodeClaim store's lock, and then releases the budget the hold held, so the hold holds nothing, and returns false. A
// caller that disrupts nominated nodes on purpose, as repair does an uninitialized node pods wait for, passes false. A
// node that's being deleted already is marked, and holds nothing more.
func (h *DisruptionHold) Mark(refuseNominated bool) bool {
	// A refused Reserve returns a nil hold.
	mark, _, _ := h.deletion.nodeClaims.deleting.Reserve(h.nodeClaimName, []string{h.nodeClaimName}, markedForDeletion, h.ttl, nil,
		func(_ string, e NodeClaimEntry) bool {
			return e.Object != nil && (!refuseNominated || !Nominated(e))
		})
	if mark == nil {
		h.Release()
		return false
	}
	h.mark = mark
	return true
}

func markedForDeletion(state.Value[bool], bool) state.Value[bool] { return state.Value[bool]{V: true} }

// Release ends the node's deletion mark and its budget hold, for a command that won't disrupt the node. Release of a
// nil DisruptionHold does nothing.
func (h *DisruptionHold) Release() {
	if h == nil {
		return
	}
	h.mark.Release()
	h.budget.Release()
}

// Nomination is the handle of the nominations of NodeClaims' nodes for pending pods, which the provisioner holds. Each
// pod a scheduling pass places on a node holds one nomination of it, which lapses NominationWindow after it's
// reserved, and notifies the lapse; readers read them with Nominated.
type Nomination struct {
	nodeClaims *NodeClaims
}

// minNominationWindow is the shortest a nomination holds.
const minNominationWindow = 10 * time.Second

// NominationWindow is how long a nomination holds: twice the batch's longest duration, and at least 10s.
func NominationWindow(ctx context.Context) time.Duration {
	return max(2*options.FromContext(ctx).BatchMaxDuration, minNominationWindow)
}

func newNomination(n *NodeClaims) *Nomination { return &Nomination{nodeClaims: n} }

// Nominate records that a scheduling pass placed the pending pods on the NodeClaim's node, each for the
// NominationWindow of ctx's options from now: a pod nominated again for the same node extends its nomination, without
// notifying, and one nominated for another node moves its nomination there. It nominates none of them for a NodeClaim
// cluster state doesn't hold, or one that's Deleting, such as one the disruption queue marked since the pass read it,
// under the NodeClaim store's lock, as a deletion mark refuses a nominated node, so neither lands on the other. Each
// nomination is Set, so it ends on its own, at its TTL or with its pod, and the caller keeps nothing. It returns
// whether it nominated every pod, stopping at the first refusal.
func (n *Nomination) Nominate(ctx context.Context, nodeClaimName string, pods ...types.NamespacedName) bool {
	ttl := NominationWindow(ctx)
	for _, pod := range pods {
		if _, ok := n.nodeClaims.nominations.Set(pod, []string{nodeClaimName}, 1, ttl,
			func(_ string, e NodeClaimEntry) bool { return e.Object != nil && !ViewOfNodeClaim(e).Deleting() }); !ok {
			return false
		}
	}
	return true
}

// BufferPodCount is the count of the virtual CapacityBuffer pods the provisioner's last scheduling pass placed on a
// NodeClaim's node, and the UID of the NodeClaim it was placed on, so that a NodeClaim recreated under the name doesn't
// read it.
type BufferPodCount struct {
	UID   types.UID
	Count int
}

// BufferPods is the handle of the buffer pod counts on NodeClaims' nodes, a plain store keyed by NodeClaim name, which
// the provisioner, its one writer, holds: virtual pods never bind, and each pass replaces the whole set.
type BufferPods struct {
	nodeClaims *NodeClaims
}

func newBufferPods(n *NodeClaims) *BufferPods {
	return &BufferPods{nodeClaims: n}
}

// Replace replaces the buffer pod counts with counts, by NodeClaim name. The provisioner calls it after each
// scheduling pass with the virtual buffer pods it placed on each node; a node missing from counts no longer hosts any,
// and its count drops, as does that of a NodeClaim gone since the last pass. A NodeClaim cluster state doesn't hold is
// skipped. Each count is recorded with the UID of the NodeClaim it's of.
func (b *BufferPods) Replace(counts map[string]int) {
	store := b.nodeClaims.bufferPods
	for name := range store.List(client.UnsafeDisableDeepCopy) {
		if _, ok := counts[name]; !ok {
			store.Feed(name, BufferPodCount{})
		}
	}
	for name, count := range counts {
		e, ok := b.nodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		if !ok || count == 0 {
			store.Feed(name, BufferPodCount{})
			continue
		}
		store.Feed(name, BufferPodCount{UID: e.Object.UID, Count: count})
	}
}
