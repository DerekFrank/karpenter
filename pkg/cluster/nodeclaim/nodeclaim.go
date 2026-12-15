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

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/permits"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// Derived are the fields derived about a NodeClaim from other stores. A managed node reads its NodeClaim's entry, and
// what's derived about its Node from the Node's entry (ViewOfNodeClaim).
//
// +state:derived:store=NodeClaim,key=string,object=*v1.NodeClaim,notes=Notes
type Derived struct {
	// Linked is the NodeClaim's node's Node and its requirements, contributed by the Node store keyed by each tracked
	// Node's owner reference, from the Node's object and Requirements alone (linkInputs): a pod event writes the Node's
	// entry and not this one. What the Node's entry derives from other stores, its usage, CSI drivers, daemon overhead
	// and repair policy matches, stays on the Node's entry, which ViewOfNodeClaim and LinkedNodeEntry Get at read time.
	// It's the zero LinkedNode while the NodeClaim is in flight, before registration sets the owner reference, and once
	// the Node is gone.
	Linked LinkedNode
	// Cost is what the NodeClaim costs per hour: the price the NodeClaimPriceProvider gives for the NodeClaim alone, or
	// its offering's price, from its own PricedInstanceType and PriceOverlays, with the NodeOverlays its own labels meet
	// applied: those carry its NodePool's name and template labels from its creation, so a NodePool's labels changed
	// since don't reprice it. It's 0 for a NodeClaim without every costLabel, one the provider doesn't price alone
	// whose NodeClass's instance types aren't published, with its NodeOverlays evaluated, for its current generation,
	// or one nothing prices. Derived from the NodeClaim's own entry (costOf).
	Cost float64
	// PricedInstanceType is the instance type the NodeClaim is priced as (pricedOfferingOf), as the provider reported
	// it, contributed by the instance type store (instanceTypesOf), and nil while it isn't published. Its Cost reads
	// its offering from it.
	PricedInstanceType SharedInstanceType
	// PriceOverlays are the price adjustments of the NodeOverlays pricing each offering of PricedInstanceType in the
	// NodeClaim's zone and capacity type, by offering, contributed by the offering store for an offering an overlay
	// prices (instanceTypesOf). Its Cost reads its offering's.
	PriceOverlays state.Map[instancetype.OfferingKey, instancetype.PriceOverlays]
	// NodeClassEvaluated is whether the NodeClaim's NodeClass has its instance types published for its current
	// generation and, with the NodeOverlay feature gate, its NodeOverlays evaluated at it (InstanceTypes.evaluated),
	// contributed by the NodeClass stores (instanceTypesOf). Its Cost waits on it.
	NodeClassEvaluated bool
	// Deleting is whether the NodeClaim is being deleted or its instance is terminating (deleted), derived from its own
	// object, or the disruption queue has its node marked for deletion, a permit on this field (Marks) that the first
	// replaces: a NodeClaim contributes false, nothing, until it's deleting. It's permitted, so read it only through a NodeView's Deleting, which combines it with deleted, so a reader
	// never sees the one commit before the self-Deriver catches up with the object.
	//
	// +state:permits
	Deleting Deleting
}

// Notes are the records about a NodeClaim that no rebuild from the objects reproduces: what the provisioner's
// scheduling passes placed on its node.
type Notes struct {
	// Nominated is whether a recent scheduling pass placed a pending pod on the node, noted by the provisioner until
	// NominationWindow after its last nomination (Nomination), a note field nothing else writes. Read it through
	// Nominated.
	//
	// +state:notes
	Nominated bool
	// BufferPods is how many virtual CapacityBuffer pods the provisioner's last scheduling pass placed on the node, a
	// note field the BufferPods handle jots, which goes with the NodeClaim, so that a NodeClaim recreated under the
	// name doesn't read it. Read it through BufferPodsOf.
	//
	// +state:notes
	BufferPods BufferPodCount
}

// Deleting is whether a NodeClaim is deleting: its own contribution to its Derived.Deleting, and the field itself, so
// that a deletion mark is permitted on it.
type Deleting bool

// Update returns d, which sets the field, as a state.Value does.
func (d Deleting) Update(Deleting, Deleting) Deleting { return d }

// Equal compares the values.
func (d Deleting) Equal(o Deleting) bool { return d == o }

// nominationInputs is what invalidates a nomination of a NodeClaim's node: the NodeClaim, by UID, and whether it's
// Deleting, so that a nomination decided on an entry the disruption queue has since marked, or another NodeClaim of
// the name, lands nowhere.
//
// +state:equal
type nominationInputs struct {
	UID      types.UID
	Deleting bool
}

func nominationInputsOf(e Entry) nominationInputs {
	return nominationInputs{UID: e.Object.UID, Deleting: LinkedViewOfNodeClaim(e).Deleting()}
}

// BufferPodCount is the count of the virtual CapacityBuffer pods the provisioner's last scheduling pass placed on a
// NodeClaim's node: the field, and what the BufferPods handle jots on it, which replaces it.
type BufferPodCount int

// Update returns b, which sets the field, as a state.Value does.
func (b BufferPodCount) Update(BufferPodCount, BufferPodCount) BufferPodCount { return b }

// Equal compares the counts.
func (b BufferPodCount) Equal(o BufferPodCount) bool { return b == o }

// LinkedNode is the tracked Node whose owner reference names a NodeClaim, and a reference to its requirements, which
// the Node's entry derives from its labels alone. What the Node's entry derives from other stores, its usage, CSI
// drivers, daemon overhead and repair policy matches, stays on the Node's entry: a reader of them Gets the Node this
// names from the Node store (LinkedNodeEntry), so each is computed and stored once.
type LinkedNode struct {
	// Node is the Node, or nil for none. It's the Node store's object, read-only.
	Node *corev1.Node
	// Requirements are the Node's entry's Requirements, shared with it. They're empty while Node is nil.
	Requirements scheduling.SharedRequirements
}

// linkInputs is the subset of a Node's entry its NodeClaim's Linked reads: the Node, and its Requirements by
// reference, which the Node's entry replaces only when its labels' requirements change. A pod binding to the Node,
// which moves only its Usage, leaves both as they were, so it writes nothing to the NodeClaim's entry.
//
// +state:equal
type linkInputs struct {
	Node         *corev1.Node
	Requirements sameRequirements
}

func linkInputsOf(_ string, e node.Entry) linkInputs {
	return linkInputs{Node: e.Object, Requirements: sameRequirements{e.Derived.Requirements}}
}

// sameRequirements are a Node's Requirements, compared by reference (Same) rather than by walking them.
type sameRequirements struct{ r scheduling.SharedRequirements }

// Equal returns whether both are the same requirements, by reference.
func (s sameRequirements) Equal(o sameRequirements) bool { return s.r.Same(o.r) }

// objectOf is the object subset of a NodeClaim's entry, for a Deriver that reads the NodeClaim alone, so that a
// write of the NodeClaim's Derived, such as its Linked Node, recomputes nothing.
func objectOf(_ string, e Entry) Object { return Object{Object: e.Object} }

var (
	// ByProviderID indexes the NodeClaims by providerID.
	ByProviderID = state.IndexOn(func(_ string, e Entry) []string {
		return lo.Ternary(e.Object.Status.ProviderID != "", []string{e.Object.Status.ProviderID}, nil)
	})
	// byUID indexes the NodeClaims by UID, which a tracked Node's owner reference resolves to (linked).
	byUID = state.IndexOn(func(_ string, e Entry) []types.UID {
		return lo.Ternary(e.Object.UID != "", []types.UID{e.Object.UID}, nil)
	})
	// ByNodePool indexes the NodeClaims by their NodePool label.
	ByNodePool = state.IndexOn(func(_ string, e Entry) []string {
		return lo.Ternary(e.Object.Labels[v1.NodePoolLabelKey] != "", []string{e.Object.Labels[v1.NodePoolLabelKey]}, nil)
	})
)

// OfNodePool returns the NodeClaims of the NodePool, read from the NodeClaims' index by NodePool label (ByNodePool)
// rather than a scan of every node. An entry that changed since the index read its keys may have left the NodePool, so
// each is checked for its label again. They're the store's own.
func OfNodePool(nodeClaims Reader, nodePoolName string) []*v1.NodeClaim {
	return state.Objects(state.Where(ByNodePool.List(nodeClaims, nodePoolName), func(e Entry) bool {
		return e.Object.Labels[v1.NodePoolLabelKey] == nodePoolName
	}))
}

// deleting is the self-Deriver of Derived.Deleting, which replaces the deletion marks.
var deleting = state.SelfDeriverOf(objectOf, func(name string, _ Object) string { return name },
	func(_ string, o Object) Deleting { return Deleting(Deleted(o.Object)) },
	Fields.Deleting)

// Writers are the writers of the NodeClaims' permit and note fields, each field's one writer, which New attaches to the
// store it builds and cluster.State hands to the controller that writes the field.
type Writers struct {
	// Deleting issues the deletion marks, for the disruption queue (Marks, through nodepool.Deletion).
	Deleting *state.Issuer[string, string, *v1.NodeClaim, Derived, Notes, Deleting]
	// Nominated writes the nominations of the NodeClaims' nodes for pending pods, for the provisioner (Nomination).
	Nominated *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, bool, state.Value[bool]]
	// BufferPods writes the buffer pod counts on the NodeClaims' nodes, for the provisioner (BufferPods).
	BufferPods *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, BufferPodCount, BufferPodCount]
}

// New returns the NodeClaim store, and the Writers of its permit and note fields, which follows from, the newest version of each NodeClaim of a NodeClass kind in
// managed, with the fields derived about each: its Deleting, from its own object; its Linked Node, from nodes; its
// nomination, noted by the provisioner; its PricedInstanceType, PriceOverlays and NodeClassEvaluated, from instanceTypes and its
// NodeClasses; and its Cost, from those, priced with ctx.
//
// The store is the NodeClaims of the cloud provider's node classes, by name: an object store over the newest version of
// each NodeClaim, and the store of managed nodes, launched or in flight. The NodeClaim is the source of truth for
// Karpenter's view of the nodes it manages, so the permits and notes on a node, its deletion mark, nominations and buffer pods, live
// on its NodeClaim's entry and end with it. Disruption, static provisioning, limits and nominations read only this
// store.
//
// It's the one object store with a filter: a NodeClaim of another provider's node class is no node of Karpenter's, and
// every reader, a Deriver's key, a List, a Get and a controller's source, would otherwise have to leave it out.
//
//statelint:builder
func New(ctx context.Context, g *state.Gate, clk clock.Clock, from *overlay.Source, managed []schema.GroupKind, nodes node.Reader,
	instanceTypes *instancetype.Stores) (*Store, Writers) {
	// A nomination is jotted Since the entry the provisioner read, so one that lands on a NodeClaim marked or replaced
	// since is refused.
	w := Writers{
		Deleting:   state.IssuerOf(Fields.Deleting, state.OnExpire(permits.CountExpiry(metrics.NodeClaimPermitStore))),
		Nominated:  state.NotetakerOf(Fields.Nominated, state.InvalidatedBy(nominationInputsOf)),
		BufferPods: state.NotetakerOf(Fields.BufferPods),
	}
	opts := []state.StoreOption{state.WithClock(clk),
		state.WithFilter(func(nodeClaim *v1.NodeClaim) bool {
			return nodeClaim.Spec.NodeClassRef != nil && slices.Contains(managed, nodeClaim.Spec.NodeClassRef.GroupKind())
		}),
		state.WithIndex(ByProviderID), state.WithIndex(byUID), state.WithIndex(ByNodePool),
		state.WithDeriver(deleting), state.WithDeriver(linked(nodes)),
	}
	opts = append(opts, instanceTypesOf(instanceTypes)...)
	opts = append(opts, state.WithDeriver(costOf(ctx)),
		state.WithIssuer(w.Deleting), state.WithNotetaker(w.Nominated), state.WithNotetaker(w.BufferPods))
	return state.NewObjectStore[string, *v1.NodeClaim, Derived, Notes](from, g, opts...), w
}

// linked carries each tracked Node and its requirements to the Linked field of the entry of the NodeClaim its owner
// reference names, by its UID (linkedNodeKey). It reads only the Node's object and Requirements (linkInputs), so a pod
// bound to the Node leaves the NodeClaim's entry as it was, and its selector resolves through the NodeClaims' UIDs, so
// a NodeClaim that appears, or is recreated under the name, is joined in its own write.
func linked(nodes node.Reader) *state.Deriver[string, string, *v1.NodeClaim, Derived, Notes, linkedNode] {
	return state.DeriverOf(state.SubsetOf(nodes, linkInputsOf), linkedNodeKey, linkedNodeOf,
		Fields.Linked)
}

// Launched returns whether the NodeClaim has a providerID: its instance exists.
func Launched(e Entry) bool { return e.Object != nil && e.Object.Status.ProviderID != "" }

// LaunchedEntries returns the entries of the launched NodeClaims (Launched), the nodes disruption considers, with the
// store's own objects: never change one.
func LaunchedEntries(nodeClaims Reader) []Entry {
	var entries []Entry
	for _, e := range state.Where(nodeClaims.List(), Launched) {
		entries = append(entries, e)
	}
	return entries
}

// Registered returns whether the managed node's Node is linked and carries the registered label.
func Registered(e Entry) bool { return registered(e.Object, e.Derived.Linked.Node) }

// InFlight returns whether the managed node has no Node yet: it's launching, or its Node is registering.
func InFlight(e Entry) bool { return e.Derived.Linked.Node == nil }

// Nominated returns whether the managed node was the target of a pending pod in a recent scheduling pass, within
// NominationWindow of the last.
func Nominated(e Entry) bool { return e.Notes.Nominated }

// HasBufferPods returns whether the provisioner's last scheduling pass placed a virtual buffer pod on the managed node
// of e, the NodeClaim's entry.
func HasBufferPods(e Entry) bool { return BufferPodsOf(e) > 0 }

// BufferPodsOf returns how many virtual buffer pods the provisioner's last scheduling pass placed on the managed node
// of e, the NodeClaim's entry: a count set for another NodeClaim of the same name went with it.
func BufferPodsOf(e Entry) int { return int(e.Notes.BufferPods) }

// linkedNodeKey is the NodeClaim a tracked Node links to: the one whose UID its owner reference names. A Node
// whose owner reference names another UID, such as one left from an earlier NodeClaim of the same name, links to
// nothing.
func linkedNodeKey(_ string, e linkInputs) state.GenericSelector[string] {
	if !node.Tracked(e.Node) {
		return nil
	}
	owner, ok := node.OwnerReference(e.Node)
	if !ok {
		return nil
	}
	return state.Containing(byUID, owner.UID)
}

// linkedNodeOf is a tracked Node's contribution to the NodeClaim its owner reference names: the Node and its
// requirements. A NodeClaim has one such Node, as a Value needs; were two to name it, the last to change would be its
// Node, and the first to leave would zero it.
func linkedNodeOf(_ string, e linkInputs) linkedNode {
	return linkedNode{v: LinkedNode{Node: e.Node, Requirements: e.Requirements.r}}
}

// Equal reports whether both are the same Node's, by reference: a Node entry's fields never change once stored.
func (n LinkedNode) Equal(o LinkedNode) bool {
	return n.Node == o.Node && n.Requirements.Same(o.Requirements)
}

// linkedNode is a tracked Node's contribution to its NodeClaim's Linked, as a state.Value of it would be, compared
// with LinkedNode's Equal directly, so that a compare on every change of a Node's entry boxes no LinkedNode.
type linkedNode struct{ v LinkedNode }

// Update returns the Node's LinkedNode.
func (l linkedNode) Update(LinkedNode, linkedNode) LinkedNode { return l.v }

func (l linkedNode) Equal(o linkedNode) bool { return l.v.Equal(o.v) }

// Deleted returns whether the NodeClaim is being deleted or its instance is terminating: the NodeClaim's own part of
// NodeView.Deleting, which a Deriver of the object subset, reading neither the deletion mark nor the linked Node,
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

// Object is the object subset of a NodeClaim's entry, for a Deriver whose key and contribution read the NodeClaim
// alone.
type Object = state.Object[*v1.NodeClaim]

// ObjectSubset is the Subset of each NodeClaim's entry that is the NodeClaim (Objects).
type ObjectSubset = state.Subset[string, *v1.NodeClaim, Derived, Notes, Object]

// DeletingForLimits returns whether a NodeClaim counts as deleting toward its NodePool's Usage and NodeClaims and its
// quotas' usage: it has a deletionTimestamp or its DisruptionReason condition is true.
func DeletingForLimits(nodeClaim *v1.NodeClaim) bool {
	return !nodeClaim.DeletionTimestamp.IsZero() || ConditionTrue(nodeClaim, v1.ConditionTypeDisruptionReason)
}

// Marks is the handle of the deletion marks on NodeClaims' nodes, for nodepool.Deletion, their one writer, which takes
// one only with a permit of the node's disruption against its NodePool's disruption budget. A mark is a permit on the
// NodeClaim's Derived.Deleting, replaced once the NodeClaim is being deleted or its instance is terminating.
type Marks struct {
	clock  clock.Clock
	issuer *state.Issuer[string, string, *v1.NodeClaim, Derived, Notes, Deleting]
}

// NewMarks returns the handle of the deletion marks on the NodeClaims' nodes, issued through issuer,
// Writers.Deleting, each until a ttl from now on clk.
func NewMarks(clk clock.Clock, issuer *state.Issuer[string, string, *v1.NodeClaim, Derived, Notes, Deleting]) *Marks {
	return &Marks{clock: clk, issuer: issuer}
}

// Mark marks the NodeClaim's node for deletion, for ttl from now, or until it's surrendered for a ttl of 0, so it reads as Deleting and its pods as reschedulable,
// and returns the mark, which Surrender ends. It refuses, returning nil, a NodeClaim cluster state no longer holds, and,
// with refuseNominated, a node nominated for a pending pod, under the NodeClaim store's lock.
func (m *Marks) Mark(nodeClaimName string, ttl time.Duration, refuseNominated bool) *state.Permit {
	// A refused Issue returns a nil permit.
	mark, _, _ := m.issuer.Issue(nodeClaimName, []string{nodeClaimName}, markedForDeletion, nil,
		func(_ string, e Entry) bool {
			return e.Object != nil && (!refuseNominated || !Nominated(e))
		}, permits.For(m.clock, ttl)...)
	return mark
}

func markedForDeletion(Deleting, bool) Deleting { return true }

// Nomination is the handle of the nominations of NodeClaims' nodes for pending pods, which the provisioner notes. A
// scheduling pass that places pending pods on a node nominates it, a note on its NodeClaim's entry that lapses
// NominationWindow after the last nomination, and notifies the lapse; readers read it with Nominated.
type Nomination struct {
	nodeClaims Reader
	clock      clock.Clock
	notes      *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, bool, state.Value[bool]]
}

// LaunchTimeout is how long a NodeClaim may go unlaunched: the NodeClaim liveness controller deletes one whose Launched
// condition hasn't gone true this long after it was set, and a limit permit for a NodeClaim about to be created lasts
// as long (nodepool.LimitPermitTTL), so that an unlaunched NodeClaim is counted by its permit for as long as it can
// exist unlaunched. A provider may set it before it builds the controllers.
var LaunchTimeout = 5 * time.Minute

// minNominationWindow is the shortest a nomination lasts.
const minNominationWindow = 10 * time.Second

// NominationWindow is how long a nomination lasts: twice the batch's longest duration, and at least 10s.
func NominationWindow(ctx context.Context) time.Duration {
	return max(2*options.FromContext(ctx).BatchMaxDuration, minNominationWindow)
}

// NewNomination returns the handle of the nominations of the NodeClaims nodeClaims holds, noted through notes,
// Writers.Nominated, on clk.
func NewNomination(nodeClaims Reader, clk clock.Clock, notes *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, bool, state.Value[bool]]) *Nomination {
	return &Nomination{nodeClaims: nodeClaims, clock: clk, notes: notes}
}

// Nominate records that a scheduling pass placed pending pods on the NodeClaim's node, for the NominationWindow of
// ctx's options from now: a node nominated again extends its nomination, without notifying. It nominates nothing for a
// NodeClaim cluster state doesn't hold, or one that's Deleting, and refuses one that the disruption queue marked, or
// that another NodeClaim of the name replaced, since it read the entry, under the NodeClaim store's lock, as a deletion
// mark refuses a nominated node, so neither lands on the other. The nomination is a note, so it ends on its own, at its
// window's end or with its NodeClaim, and the caller keeps nothing. It returns whether it nominated the node.
func (n *Nomination) Nominate(ctx context.Context, nodeClaimName string) bool {
	e, ok := n.nodeClaims.Get(nodeClaimName)
	if !ok || LinkedViewOfNodeClaim(e).Deleting() {
		return false
	}
	_, ok = n.notes.Jot(nodeClaimName, state.Value[bool]{V: true}, state.Since(e), state.Until(n.clock.Now().Add(NominationWindow(ctx))))
	return ok
}

// BufferPods is the handle of the buffer pod counts on NodeClaims' nodes, a note field of each NodeClaim's entry
// (Notes.BufferPods), which the provisioner, its one writer, notes: virtual pods never bind, and each pass replaces
// the whole set.
type BufferPods struct {
	nodeClaims Reader
	notes      *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, BufferPodCount, BufferPodCount]
}

// NewBufferPods returns the handle of the buffer pod counts, read from nodeClaims and noted through notes,
// Writers.BufferPods.
func NewBufferPods(nodeClaims Reader, notes *state.Notetaker[string, *v1.NodeClaim, Derived, Notes, BufferPodCount, BufferPodCount]) *BufferPods {
	return &BufferPods{nodeClaims: nodeClaims, notes: notes}
}

// Replace replaces the buffer pod counts with counts, by NodeClaim name. The provisioner calls it after each
// scheduling pass with the virtual buffer pods it placed on each node; a node missing from counts no longer hosts any,
// and its count drops, as does that of a NodeClaim gone since the last pass. A NodeClaim cluster state doesn't hold is
// skipped, as a Jot is, and a zero count ends the note. Each count is noted for the NodeClaim the store holds, and goes
// with it.
func (b *BufferPods) Replace(counts map[string]int) {
	for name, e := range b.nodeClaims.List() {
		if e.Notes.BufferPods != 0 && counts[name] == 0 {
			b.notes.Jot(name, 0)
		}
	}
	for name, count := range counts {
		b.notes.Jot(name, BufferPodCount(count))
	}
}
