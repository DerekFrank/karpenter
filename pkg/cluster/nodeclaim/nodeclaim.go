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

package nodeclaim

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/bound"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about a NodeClaim from other stores. A managed node reads only its NodeClaim's entry.
//
// +state:derived:store=NodeClaim,key=string,object=*v1.NodeClaim
type Derived struct {
	// Linked is the NodeClaim's node's Node and what that Node's entry carries, contributed by the Node store keyed by
	// each tracked Node's owner reference. A pod event writes the Node's entry, then this one. It's the zero LinkedNode
	// while the NodeClaim is in flight, before registration sets the owner reference, and once the Node is gone.
	Linked LinkedNode
	// Cost is what the NodeClaim costs per hour: the price the NodeClaimPriceProvider gives for the NodeClaim alone, or
	// its offering's price, from its own PricedInstanceType and PriceOverlays, with the NodeOverlays its own labels meet
	// applied: those carry its NodePool's name and template labels from its creation, so a NodePool's labels changed
	// since don't reprice it. It's 0 for a NodeClaim without every costLabel, one the provider doesn't price alone
	// whose NodeClass's instance types aren't published, with its NodeOverlays evaluated, for its current generation,
	// or one nothing prices. Derived from the NodeClaim's own entry (costOf).
	Cost float64
	// InstanceTypes are the instance types the NodeClaim could launch as while it's in flight
	// (launchOptionsInputs.options) that the instance type store holds, each its LaunchOption, contributed by the
	// instance type store to the NodeClaims whose launch options contain it (instanceTypesOf). Its contributions to its
	// NodePool's and quotas' limits read them (launchCapacity). It's empty once the NodeClaim has launched capacity.
	InstanceTypes state.Map[instancetype.Key, LaunchOption] // bounded: launch options
	// LaunchCapacity is the largest capacity the NodeClaim could launch with while it's in flight, from its own
	// InstanceTypes, labels and requirements (launchInputs.capacity), nil until its InstanceTypes hold every one of its
	// launch options, derived once per change of those (launchCapacity). Its contributions to its NodePool's and
	// quotas' usage read it until it has launched capacity (LaunchCapacity).
	LaunchCapacity resources.Resources // bounded: resource names
	// PricedInstanceType is the instance type the NodeClaim is priced as (pricedOfferingOf), as the provider reported
	// it, contributed by the instance type store (instanceTypesOf), and nil while it isn't published. Its Cost reads
	// its offering from it.
	PricedInstanceType SharedInstanceType
	// PriceOverlays are the price adjustments of the NodeOverlays pricing each offering of PricedInstanceType in the
	// NodeClaim's zone and capacity type, by offering, contributed by the offering store for an offering an overlay
	// prices (instanceTypesOf). Its Cost reads its offering's.
	PriceOverlays state.Map[instancetype.OfferingKey, instancetype.PriceOverlays] // bounded: an instance type's reservations in a zone
	// NodeClassEvaluated is whether the NodeClaim's NodeClass has its instance types published for its current
	// generation and, with the NodeOverlay feature gate, its NodeOverlays evaluated at it (InstanceTypes.evaluated),
	// contributed by the NodeClass stores (instanceTypesOf). Its Cost waits on it.
	NodeClassEvaluated bool
	// Deleting is whether the NodeClaim is being deleted or its instance is terminating (deleted), derived from its own
	// object, or the disruption queue holds its node marked for deletion, a hold on this field (Marks) that the first
	// covers. It's held, so read it only through ViewOfNodeClaim(e).Deleting, which combines it with deleted, so a reader
	// never sees the one commit before the self-DerivedField catches up with the object.
	//
	// +state:holds
	Deleting Deleting
	// Nominations counts the pending pods a recent scheduling pass placed on the node, each one the pod Sets for
	// NominationWindow (Nomination), a held-only field nothing else sets. Read it through Nominated.
	//
	// +state:holds,source=types.NamespacedName
	Nominations Nominations
	// BufferPods is how many virtual CapacityBuffer pods the provisioner's last scheduling pass placed on the node, a
	// held-only field the BufferPods handle sets, which goes with the NodeClaim, so that a NodeClaim recreated under the
	// name doesn't read it. Read it through BufferPodCount.
	//
	// +state:holds
	BufferPods BufferPodCount
}

// Deleting is whether a NodeClaim is deleting: its own contribution to its Derived.Deleting, and the field itself, so
// that a deletion mark is held on it.
type Deleting bool

// Update returns d, which sets the field, as a state.Value does.
func (d Deleting) Update(Deleting, Deleting) Deleting { return d }

// Equal compares the values.
func (d Deleting) Equal(o Deleting) bool { return d == o }

// Covers returns whether the NodeClaim is deleting, which covers its deletion mark.
func (d Deleting) Covers(Deleting) bool { return bool(d) }

// Nominations counts a node's nominations: each pod's contribution to its Derived.Nominations, and the field itself,
// so that a nomination is held on it.
type Nominations int

// Update returns f with n in place of prev.
func (n Nominations) Update(f Nominations, prev Nominations) Nominations { return f + n - prev }

// Equal compares the counts.
func (n Nominations) Equal(o Nominations) bool { return n == o }

// Covers returns whether n nominates anything: a pod's own contribution is none, so it never covers a nomination.
func (n Nominations) Covers(Nominations) bool { return n != 0 }

// BufferPodCount is the count of the virtual CapacityBuffer pods the provisioner's last scheduling pass placed on a
// NodeClaim's node: the field, and what the BufferPods handle sets on it.
type BufferPodCount int

// Update returns b, which sets the field, as a state.Value does.
func (b BufferPodCount) Update(BufferPodCount, BufferPodCount) BufferPodCount { return b }

// Equal compares the counts.
func (b BufferPodCount) Equal(o BufferPodCount) bool { return b == o }

// Covers returns whether b counts any pod.
func (b BufferPodCount) Covers(BufferPodCount) bool { return b != 0 }

// LinkedNode is the tracked Node whose owner reference names a NodeClaim, and the usage on that Node's entry. The
// repair policies the Node's conditions match stay on the Node's entry (node.Derived.RepairPolicyMatches): a reader of
// them Gets the Node this names from the Node store.
type LinkedNode struct {
	// Node is the Node, or nil for none. It's the Node store's object, read-only.
	Node *corev1.Node
	// Usage is the usage on Node's entry: the pods bound to it (requests, limits, host ports, volumes, DaemonSet usage,
	// pod counts). It's empty while Node is nil.
	Usage node.Usage
	// CSIDrivers are the drivers of the Node's CSINode, from its entry. They're empty while Node is nil.
	CSIDrivers node.CSIDrivers // bounded: CSI drivers per node
	// Requirements are the Node's labels as requirements, from its entry. They're empty while Node is nil.
	Requirements scheduling.SharedRequirements
	// DaemonOverhead is the Node's daemon overhead, from its entry. It's nil while Node is nil.
	DaemonOverhead *node.DaemonOverhead
}

// Index is an index of the NodeClaims by values of type V bound to the NodeClaim store, such as
// NodeClaimsByProviderID.
type Index[V comparable] = bound.Index[string, *v1.NodeClaim, Derived, V]

// Store is the NodeClaims of the cloud provider's node classes, by name: an object store over the newest version of
// each NodeClaim, and the store of managed nodes, launched or in flight. The NodeClaim is the source of truth for
// Karpenter's view of the nodes it manages, so the holds on a node, its deletion mark, nominations and buffer pods, live
// on its NodeClaim's entry and end with it. Disruption, static provisioning, limits and nominations read only this
// store.
//
// It's the one object store with a filter: a NodeClaim of another provider's node class is no node of Karpenter's, and
// every reader, a DerivedField's key, a List, a Get and a controller's source, would otherwise have to leave it out.
type Store struct {
	Reader
	store *objectStore
	// byProviderID and byNodePool are ByProviderID and ByNodePool, bound to the store.
	byProviderID *Index[string]
	byNodePool   *Index[string]
	// disruptionInputs is DisruptionInputs.
	disruptionInputs *state.Subset[string, *v1.NodeClaim, Derived, disruptionInputs]
	// objects is the Subset of each NodeClaim's entry that is the NodeClaim, for a DerivedField that reads it alone.
	objects *ObjectSubset
}

// objectOf is the object subset of a NodeClaim's entry, for an index or a DerivedField that reads the NodeClaim alone,
// so that a write of the NodeClaim's Derived, such as each of its launch options' LaunchOption, indexes nothing.
func objectOf(_ string, e Entry) Object { return Object{Object: e.Object} }

var (
	// ByProviderID indexes the NodeClaims by providerID (State.NodeClaimsByProviderID).
	ByProviderID = state.IndexOnSubset(objectOf, func(_ string, o Object) []string {
		return lo.Ternary(o.Object.Status.ProviderID != "", []string{o.Object.Status.ProviderID}, nil)
	})
	// byUID indexes the NodeClaims by UID, which a tracked Node's owner reference resolves to (linked).
	byUID = state.IndexOnSubset(objectOf, func(_ string, o Object) []types.UID {
		return lo.Ternary(o.Object.UID != "", []types.UID{o.Object.UID}, nil)
	})
	// ByNodePool indexes the NodeClaims by their NodePool label.
	ByNodePool = state.IndexOnSubset(objectOf, func(_ string, o Object) []string {
		return lo.Ternary(o.Object.Labels[v1.NodePoolLabelKey] != "", []string{o.Object.Labels[v1.NodePoolLabelKey]}, nil)
	})
)

// deleting is the self-DerivedField of Derived.Deleting, which holds the deletion marks.
var deleting = state.DeriveFromSelf(objectOf, func(name string, _ Object) string { return name },
	func(_ string, o Object) Deleting { return Deleting(Deleted(o.Object)) },
	func(f *Derived) *Deleting { return &f.Deleting },
	state.OnExpire(holds.CountExpiry(metrics.NodeClaimClaimStore)))

// New returns the NodeClaim store, which follows from, the newest version of each NodeClaim of a NodeClass kind in
// managed, with the fields derived about each: its Deleting, from its own object; its Linked Node, from nodes; its
// Nominations, from pods; its InstanceTypes, PricedInstanceType, PriceOverlays and NodeClassEvaluated, from
// instanceTypes and nodeClasses; its LaunchCapacity, from those; and its Cost, priced with ctx.
func New(ctx context.Context, clk clock.Clock, from *overlay.Source, managed []schema.GroupKind, nodes *node.Store, pods *pod.Store,
	instanceTypes *instancetype.Store, nodeClasses *nodeclass.Store) *Store {
	opts := []state.StoreOption{state.WithClock(clk),
		state.WithFilter(func(nodeClaim *v1.NodeClaim) bool {
			return nodeClaim.Spec.NodeClassRef != nil && slices.Contains(managed, nodeClaim.Spec.NodeClassRef.GroupKind())
		}),
		state.WithIndex(ByProviderID), state.WithIndex(byUID), state.WithIndex(ByNodePool),
		state.WithDerived(deleting), state.WithDerived(linked(nodes)), state.WithDerived(nominations(pods)),
	}
	opts = append(opts, instanceTypesOf(instanceTypes, nodeClasses)...)
	opts = append(opts, state.WithDerived(launchCapacity), state.WithDerived(costOf(ctx)))
	store := state.NewObjectStore[string, *v1.NodeClaim, Derived](from, opts...)
	return &Store{
		Reader:           store.Reader,
		store:            store,
		byProviderID:     bound.New(ByProviderID, store.Reader),
		byNodePool:       bound.New(ByNodePool, store.Reader),
		disruptionInputs: state.SubsetOf(store.Reader, disruptionInputsOf),
		objects:          state.ObjectSubset(store.Reader),
	}
}

// nominations derives Derived.Nominations from the pods, a held-only field only Set moves: a pod's own contribution is
// to no NodeClaim, since a nomination holds until its TTL and is never covered, and what it Sets is keyed by the
// NodeClaim the scheduling pass placed the pod on, an in-flight one among them, which no key from the pod could find.
// The pod is the source, so a pod that goes, or is recreated, ends its nomination.
func nominations(pods *pod.Store) *state.DerivedField[types.NamespacedName, string, *v1.NodeClaim, Derived, Nominations] {
	return state.DerivedFieldOf[string, *v1.NodeClaim](state.ObjectSubset(pods.Reader),
		func(types.NamespacedName, state.Object[*corev1.Pod]) string { return "" },
		func(types.NamespacedName, state.Object[*corev1.Pod]) Nominations { return 0 },
		func(f *Derived) *Nominations { return &f.Nominations })
}

// linked carries each tracked Node and its usage to the Linked field of the entry of the NodeClaim its owner reference
// names, by its UID (linkedNodeKey). It reads the Node's whole entry, so a pod bound to the Node changes the
// NodeClaim's entry too, and its selector resolves through the NodeClaims' UIDs, so a NodeClaim that appears, or is
// recreated under the name, is joined in its own write.
func linked(nodes *node.Store) *state.DerivedField[string, string, *v1.NodeClaim, Derived, state.Value[LinkedNode]] {
	return state.DerivedFieldOf[string, *v1.NodeClaim](state.EntrySubset(nodes.Reader), linkedNodeKey, linkedNodeOf,
		func(f *Derived) *LinkedNode { return &f.Linked })
}

// Launched returns whether the NodeClaim has a providerID: its instance exists.
func Launched(e Entry) bool { return e.Object != nil && e.Object.Status.ProviderID != "" }

// Registered returns whether the managed node's Node is linked and carries the registered label.
func Registered(e Entry) bool { return registered(e.Object, e.Derived.Linked.Node) }

// InFlight returns whether the managed node has no Node yet: it's launching, or its Node is registering.
func InFlight(e Entry) bool { return e.Derived.Linked.Node == nil }

// Nominated returns whether the managed node was the target of a pending pod in a recent scheduling pass, within
// NominationWindow.
func Nominated(e Entry) bool { return e.Derived.Nominations > 0 }

// HasBufferPods returns whether the provisioner's last scheduling pass placed a virtual buffer pod on the managed node
// of e, the NodeClaim's entry.
func (n *Store) HasBufferPods(e Entry) bool { return n.BufferPodCount(e) > 0 }

// BufferPodCount returns how many virtual buffer pods the provisioner's last scheduling pass placed on the managed node
// of e, the NodeClaim's entry: a count set for another NodeClaim of the same name went with it.
func (n *Store) BufferPodCount(e Entry) int { return int(e.Derived.BufferPods) }

// linkedNodeKey is the NodeClaim a tracked Node links to: the one whose UID its owner reference names. A Node
// whose owner reference names another UID, such as one left from an earlier NodeClaim of the same name, links to
// nothing.
func linkedNodeKey(_ string, e node.Entry) state.GenericSelector[string] {
	if !node.Tracked(e.Object) {
		return nil
	}
	owner, ok := node.OwnerReference(e.Object)
	if !ok {
		return nil
	}
	return state.Containing(byUID, owner.UID)
}

// linkedNodeOf is a tracked Node's contribution to the NodeClaim its owner reference names: the Node and its usage. A
// NodeClaim has one such Node, as a Value needs; were two to name it, the last to change would be its Node, and the
// first to leave would zero it.
func linkedNodeOf(_ string, e node.Entry) state.Value[LinkedNode] {
	return state.Value[LinkedNode]{V: LinkedNode{Node: e.Object, Usage: e.Derived.Usage, CSIDrivers: e.Derived.CSIDrivers,
		Requirements: e.Derived.Requirements, DaemonOverhead: e.Derived.DaemonOverhead}}
}

// Equal reports whether both are the same Node entry's: a Node entry's fields never change once stored, so the same
// Node and the same usage maps are the same fields; equal fields in new maps compare unequal, which costs a write. It's
// the Value's comparison on every change of a Node's entry, so it compares by reference rather than reflection.
func (n LinkedNode) Equal(o LinkedNode) bool {
	return n.Node == o.Node && n.Usage.Equal(o.Usage) && len(n.CSIDrivers) == len(o.CSIDrivers) && same(n.CSIDrivers, o.CSIDrivers) &&
		n.Requirements.Same(o.Requirements) && n.DaemonOverhead == o.DaemonOverhead
}

// same returns whether two maps or two slices are the same one, by reference.
func same(a, b any) bool { return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() }

// deleted returns whether the NodeClaim is being deleted or its instance is terminating: the NodeClaim's own part of
// NodeView.Deleting, which a DeriveFrom of the object subset, reading neither the deletion mark nor the linked Node,
// reads alone.
func Deleted(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() || ConditionTrue(nodeClaim, v1.ConditionTypeInstanceTerminating)
}

func Rebooting(nodeClaim *v1.NodeClaim) bool {
	return ConditionTrue(nodeClaim, v1.ConditionTypeRebooting)
}

// conditionTrue returns whether the NodeClaim's condition is true. It reads the conditions without
// StatusConditions, which sets the NodeClaim's missing conditions Unknown, so that it never writes the NodeClaim that
// cluster state shares.
func ConditionTrue(nodeClaim *v1.NodeClaim, conditionType string) bool {
	for i := range nodeClaim.Status.Conditions {
		if nodeClaim.Status.Conditions[i].Type == conditionType {
			return nodeClaim.Status.Conditions[i].Status == metav1.ConditionTrue
		}
	}
	return false
}

// Object is the object subset of a NodeClaim's entry, for a DerivedField whose key and contribution read the NodeClaim
// alone.
type Object = state.Object[*v1.NodeClaim]

// ObjectSubset is the Subset of each NodeClaim's entry that is the NodeClaim (Objects).
type ObjectSubset = state.Subset[string, *v1.NodeClaim, Derived, Object]

// Objects is the Subset of each NodeClaim's entry that is the NodeClaim, for a DerivedField that reads it alone.
func (n *Store) Objects() *ObjectSubset { return n.objects }

// ByProviderID is ByProviderID bound to the store (State.NodeClaimsByProviderID).
func (n *Store) ByProviderID() *Index[string] { return n.byProviderID }

// ByNodePool is ByNodePool bound to the store.
func (n *Store) ByNodePool() *Index[string] { return n.byNodePool }

// Start runs the NodeClaim object store, which State.Register adds to the manager.
func (n *Store) Start(ctx context.Context) error { return n.store.Start(ctx) }

// Close closes the NodeClaim store.
func (n *Store) Close() { n.store.Close() }

// DeletingForLimits returns whether a NodeClaim counts as deleting toward its NodePool's Usage and NodeClaims and its
// quotas' usage: it has a deletionTimestamp or its DisruptionReason condition is true.
func DeletingForLimits(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() || ConditionTrue(nodeClaim, v1.ConditionTypeDisruptionReason)
}

// Marks is the handle of the deletion marks on NodeClaims' nodes, for nodepool.Deletion, their one writer, which takes
// one only with a hold of the node's disruption against its NodePool's disruption budget. A mark is a hold on the
// NodeClaim's Derived.Deleting, covered once the NodeClaim is being deleted or its instance is terminating.
type Marks struct {
	held *state.Holds[string, string, *v1.NodeClaim, Derived, Deleting]
}

// NewMarks returns the handle of the deletion marks on the NodeClaims' nodes, which holds Derived.Deleting.
func NewMarks(n *Store) *Marks { return &Marks{held: Fields.Deleting.Holds(n.store)} }

// Mark marks the NodeClaim's node for deletion, for ttl from now, so it reads as Deleting and its pods as reschedulable,
// and returns the mark, which Release ends. It refuses, returning nil, a NodeClaim cluster state no longer holds, and,
// with refuseNominated, a node nominated for a pending pod, under the NodeClaim store's lock.
func (m *Marks) Mark(nodeClaimName string, ttl time.Duration, refuseNominated bool) *state.Hold {
	// A refused Reserve returns a nil hold.
	mark, _, _ := m.held.Reserve(nodeClaimName, []string{nodeClaimName}, markedForDeletion, ttl, nil,
		func(_ string, e Entry) bool {
			return e.Object != nil && (!refuseNominated || !Nominated(e))
		})
	return mark
}

func markedForDeletion(Deleting, bool) Deleting { return true }

// Nomination is the handle of the nominations of NodeClaims' nodes for pending pods, which the provisioner holds. Each
// pod a scheduling pass places on a node holds one nomination of it, which lapses NominationWindow after it's
// reserved, and notifies the lapse; readers read them with Nominated.
type Nomination struct {
	held *state.Holds[types.NamespacedName, string, *v1.NodeClaim, Derived, Nominations]
}

// minNominationWindow is the shortest a nomination holds.
const minNominationWindow = 10 * time.Second

// NominationWindow is how long a nomination holds: twice the batch's longest duration, and at least 10s.
func NominationWindow(ctx context.Context) time.Duration {
	return max(2*options.FromContext(ctx).BatchMaxDuration, minNominationWindow)
}

// NewNomination returns the handle of the nominations, which holds Derived.Nominations.
func NewNomination(n *Store) *Nomination { return &Nomination{held: Fields.Nominations.Holds(n.store)} }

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
		if _, ok := n.held.Set(pod, []string{nodeClaimName}, 1, ttl,
			func(_ string, e Entry) bool { return e.Object != nil && !ViewOfNodeClaim(e).Deleting() }); !ok {
			return false
		}
	}
	return true
}

// BufferPods is the handle of the buffer pod counts on NodeClaims' nodes, a held-only field of each NodeClaim's entry
// (Derived.BufferPods), which the provisioner, its one writer, holds: virtual pods never bind, and each pass replaces
// the whole set.
type BufferPods struct {
	nodeClaims *Store
	held       *state.Holds[string, string, *v1.NodeClaim, Derived, BufferPodCount]
}

// NewBufferPods returns the handle of the buffer pod counts, which holds Derived.BufferPods.
func NewBufferPods(n *Store) *BufferPods {
	return &BufferPods{nodeClaims: n, held: Fields.BufferPods.Holds(n.store)}
}

// Replace replaces the buffer pod counts with counts, by NodeClaim name. The provisioner calls it after each
// scheduling pass with the virtual buffer pods it placed on each node; a node missing from counts no longer hosts any,
// and its count drops, as does that of a NodeClaim gone since the last pass. A NodeClaim cluster state doesn't hold is
// skipped. Each count is set for the NodeClaim the store holds, and goes with it.
func (b *BufferPods) Replace(counts map[string]int) {
	for name, e := range b.nodeClaims.List(client.UnsafeDisableDeepCopy) {
		if e.Derived.BufferPods != 0 && counts[name] == 0 {
			b.held.Release(name)
		}
	}
	for name, count := range counts {
		if count == 0 {
			b.held.Release(name)
			continue
		}
		b.held.Set(name, []string{name}, BufferPodCount(count), 0, func(_ string, e Entry) bool { return e.Object != nil })
	}
}
