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

package instancetype

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"

	"github.com/awslabs/operatorpkg/state"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// Key identifies one of a NodeClass's instance types, as the provider's offering source keys it.
type Key = cloudprovider.OfferingKey

// OfferingKey identifies one offering of a NodeClass's instance type: its requirements, such as its zone, capacity type
// and reservation, as their string.
type OfferingKey struct {
	NodeClass    v1.NodeClassReference
	InstanceType string
	Offering     string
}

// InstanceTypeKey is the key of the instance type the offering is of.
func (k OfferingKey) InstanceTypeKey() Key {
	return Key{NodeClass: k.NodeClass, InstanceType: k.InstanceType}
}

// OfferingKeyOf is the key of the offering o of the instance type key names.
func OfferingKeyOf(key Key, o *cloudprovider.Offering) OfferingKey {
	return OfferingKey{NodeClass: key.NodeClass, InstanceType: key.InstanceType, Offering: o.Requirements.String()}
}

// Object is one of a NodeClass's instance types as the provider's offering source reports it, with its offerings. The
// instance type is the provider's, shared and immutable: never change it.
type Object = *cloudprovider.InstanceType

// Offering is one offering of a NodeClass's instance type as the provider's offering source reports it. The offering
// is the provider's, shared and immutable: never change it.
type Offering struct {
	*cloudprovider.Offering
}

// Status is a NodeClass's entry in the status store: where the provider's offering source stands on the NodeClass.
type Status = cloudprovider.NodeClassStatus

// Evaluation is the NodeOverlay evaluation's record of a NodeClass: the shape (StatusDerived.Shape) of the instance
// types it matched the NodeOverlays against, fed by the evaluation, its one writer, through nodeoverlay.Adjustments.
type Evaluation struct {
	Shape int64
}

// StatusDerived are the fields derived about a NodeClass's status.
//
// +state:derived:store=Status,key=v1.NodeClassReference,object=Status
type StatusDerived struct {
	// Shape is the fingerprint of what matching a NodeOverlay reads of the NodeClass's instance types, from the
	// instance type store: each one's name and requirements, and its offerings' requirements, in order, hashed, and
	// summed over the instance types, wrapping. It moves with an instance type added or dropped, or one whose requirements or
	// offerings' requirements changed, and with nothing else, such as a price, so the NodeOverlay evaluation's record
	// of the shape it matched against (Evaluation) is current while it's equal. Zero is a NodeClass without instance
	// types.
	Shape int64
}

// EvaluationDerived are the fields derived about a NodeClass's NodeOverlay evaluation: none.
//
// +state:derived:store=Evaluation,key=v1.NodeClassReference,object=Evaluation
type EvaluationDerived struct{}

// Derived are the fields derived about an instance type.
//
// +state:derived:store=InstanceType,key=Key,object=Object
type Derived struct {
	// CapacityOverlays are the capacity adjustments of the NodeOverlays matching the instance type, highest weight
	// first, from the NodeOverlay evaluation's adjustments. A NodePool's read resolves them against the NodePool.
	CapacityOverlays CapacityOverlays
	// OverlaidOfferings counts the instance type's offerings that have price adjustments, from the Offerings store, so
	// that a read of an instance type no offering of which an overlay prices reads none of its offerings.
	OverlaidOfferings int
}

// OfferingDerived are the fields derived about an offering.
//
// +state:derived:store=Offering,key=OfferingKey,object=Offering
type OfferingDerived struct {
	// PriceOverlays are the price adjustments of the NodeOverlays matching the offering, highest weight first, from the
	// NodeOverlay evaluation's adjustments. A NodePool's read resolves them against the NodePool (PriceFor).
	PriceOverlays PriceOverlays
}

// CapacityAdjustmentDerived are the fields derived about an instance type's capacity adjustments, the entries of the
// synthetic store the NodeOverlay evaluation publishes them through (nodeoverlay.Adjustments): none.
//
// +state:derived:store=CapacityAdjustment,key=Key,object=CapacityOverlays
type CapacityAdjustmentDerived struct{}

// PriceAdjustmentDerived are the fields derived about an offering's price adjustments, the entries of the synthetic
// store the NodeOverlay evaluation publishes them through (nodeoverlay.Adjustments): none.
//
// +state:derived:store=PriceAdjustment,key=OfferingKey,object=PriceOverlays
type PriceAdjustmentDerived struct{}

// Entry is an instance type's entry.
type Entry = InstanceTypeEntry

// Reader reads the instance types.
type Reader = InstanceTypeReader

// Store is the instance type store.
type Store = InstanceTypeStore

// Stores are the provider's instance types, by NodeClass and name, and their offerings, by NodeClass, instance type
// and offering: flat stores of the provider's offering source (state.NewSourceStore), which hold each entry as the
// source notifies it, on the notifying goroutine, entry by entry; and each NodeClass's status, as the source reports
// it. A NodeClass's entries drop
// when the source drops them, once the NodeClass is gone; a spec change replaces them entry by entry, so a reader sees
// the earlier generation's until the source feeds the new one. A NodePool's instance types, with its NodeOverlays
// applied, are NodePool's, and whether they reflect its NodeClass's current spec is ReadinessOf's. They hold the
// NodeClass stores ReadinessOf reads, the NodeOverlay evaluation's records, and the NodeOverlay feature gate, read once
// in cluster.New, with which a NodeClass is Current only once its NodeOverlays are evaluated.
type Stores struct {
	InstanceTypes *Store
	Offerings     *OfferingStore
	Statuses      *StatusStore
	Evaluations   EvaluationReader
	NodeClasses   *nodeclass.Stores
	overlays      bool
}

// Shapes is the Subset of each instance type's shape, for a source that wakes on what a NodePool's read of it reads,
// such as the provisioner's and deletion cost's. Its offerings' terms are Terms.
func Shapes(instanceTypes Reader) *state.Subset[Key, Object, Derived, struct{}, Shape] {
	return state.SubsetOf(instanceTypes, shapeOf)
}

// Terms is the Subset of each offering's terms, its price, availability, reservation capacity and the NodeOverlays
// pricing it, for a source that wakes on them, such as consolidation's.
func Terms(offerings OfferingReader) *state.Subset[OfferingKey, Offering, OfferingDerived, struct{}, OfferingTerms] {
	return state.SubsetOf(offerings, termsOf)
}

// byNodeClass indexes the instance types by their NodeClass. An entry the adjustments' Derivers keep without an
// object, for an instance type the provider no longer reports, isn't indexed.
var byNodeClass = state.IndexOn(func(k Key, e Entry) []v1.NodeClassReference {
	if e.Object == nil {
		return nil
	}
	return []v1.NodeClassReference{k.NodeClass}
})

// byInstanceType indexes the offerings by their instance type, so that a change of an instance type finds the offerings
// of it that the store holds, and drops those it no longer has.
var byInstanceType = state.IndexOn(func(k OfferingKey, e OfferingEntry) []Key {
	if e.Object.Offering == nil {
		return nil
	}
	return []Key{k.InstanceTypeKey()}
})

// New returns the instance type, offering and status stores of source, the provider's offering source, with the
// NodeOverlays' adjustments carried onto their entries' fields from capacity and price, the synthetic stores of the
// adjustments (nodeoverlay.Adjustments), keyed as the entries are: capacity, by instance type, onto
// Derived.CapacityOverlays, and price, by offering, onto OfferingDerived.PriceOverlays, each with a one-key Deriver. The
// offering store follows the instance types' offerings (offeringsOf), and each NodeClass's status carries the shape of
// its instance types (StatusDerived.Shape).
//
//statelint:builder
func New(ctx context.Context, g *state.Gate, source cloudprovider.OfferingSource, nodeClasses *nodeclass.Stores,
	capacity CapacityAdjustmentReader, price PriceAdjustmentReader, evaluations EvaluationReader) *Stores {
	offeringSource := &offeringsOf{instanceTypes: source.InstanceTypes()}
	// An instance type or an offering the provider rebuilt equal to the one held keeps the one held: it changes nothing
	// and notifies no one, and keeps what the held one caches about itself.
	offerings := state.NewSourceStore[OfferingKey, Offering, OfferingDerived, struct{}](offeringSource, g,
		state.WithEqual(func(a, b Offering) bool { return equalOfferings(a.Offering, b.Offering) }),
		state.WithIndex(byInstanceType),
		state.WithDeriver(state.DeriverOf(price,
			func(k OfferingKey, _ PriceAdjustmentEntry) OfferingKey { return k },
			func(_ OfferingKey, e PriceAdjustmentEntry) state.Value[PriceOverlays] {
				return state.Value[PriceOverlays]{V: e.Object}
			},
			OfferingFields.PriceOverlays)))
	offeringSource.held = offerings.Reader
	store := state.NewSourceStore[Key, Object, Derived, struct{}](source.InstanceTypes(), g, state.WithName("InstanceType"),
		state.WithEqual(equalInstanceTypes),
		state.WithIndex(byNodeClass),
		state.WithDeriver(state.DeriverOf(capacity,
			func(k Key, _ CapacityAdjustmentEntry) Key { return k },
			func(_ Key, e CapacityAdjustmentEntry) state.Value[CapacityOverlays] {
				return state.Value[CapacityOverlays]{V: e.Object}
			},
			InstanceTypeFields.CapacityOverlays)),
		// An offering with price adjustments counts on its instance type, so that a read knows to read its offerings.
		state.WithDeriver(state.DeriverOf(offerings.Reader,
			func(k OfferingKey, e OfferingEntry) Key {
				if e.Object.Offering == nil || len(e.Derived.PriceOverlays) == 0 {
					return Key{}
				}
				return k.InstanceTypeKey()
			},
			state.One[OfferingKey, OfferingEntry],
			InstanceTypeFields.OverlaidOfferings)))
	statuses := state.NewSourceStore[v1.NodeClassReference, Status, StatusDerived, struct{}](source.Statuses(), g,
		state.WithEqual(func(a, b Status) bool { return a.Equal(b) }),
		state.WithDeriver(state.DeriverOf(state.SubsetOf(store.Reader, offeringSource.shapeOf),
			func(k Key, s instanceTypeShape) v1.NodeClassReference {
				if s == (instanceTypeShape{}) {
					return v1.NodeClassReference{}
				}
				return k.NodeClass
			},
			func(_ Key, s instanceTypeShape) state.Sum[int64] { return state.Sum[int64]{N: s.Fingerprint} },
			StatusFields.Shape)))
	return &Stores{InstanceTypes: store, Offerings: offerings, Statuses: statuses, Evaluations: evaluations, NodeClasses: nodeClasses,
		overlays: options.FromContext(ctx).FeatureGates.NodeOverlay}
}

// Readiness is whether a NodeClass's instance types, as the stores hold them, reflect its current spec: ReadinessOf.
type Readiness int

const (
	// Pending is a NodeClass the offering source hasn't resolved at its current UID and generation yet, or, with the
	// NodeOverlay feature gate, whose NodeOverlays aren't evaluated against the instance types the stores hold for it
	// yet. The stores hold the instance types of an earlier generation, or none. It's the zero Readiness, so that a
	// Readiness no one read never reads as Current.
	Pending Readiness = iota
	// Current is a NodeClass the offering source resolved at its current UID and generation, and, with the NodeOverlay
	// feature gate, whose NodeOverlays are evaluated against the instance types the stores hold for it.
	Current
	// Failed is a NodeClass the offering source failed to resolve at its current UID and generation, or whose instance
	// types it resolved reflect an earlier generation (NodeClassStatus.ObservedGeneration). The stores hold the
	// instance types of an earlier generation, or none.
	Failed
	// Missing is a NodeClass the stores don't hold, of a kind the provider doesn't support or that doesn't exist, or the
	// NodeClass of a NodePool without one.
	Missing
)

// ReadinessOf returns whether the NodeClass ref names has its instance types resolved for its current UID and
// generation, and, with the NodeOverlay feature gate, its NodeOverlays evaluated against them. It's the one reading of
// a NodeClass's readiness: a reader that decides on a NodeClass's current spec, such as the provisioner, disruption
// and drift, reads it, and one that reads what the stores hold reads them without it. A pass that decides across
// NodePools waits while one it would decide on is Pending (Pending), and skips one that's Failed or Missing, so that one
// broken NodeClass can't block every NodePool. It reads the NodeClass's entry, its status and its evaluation, each at
// its own moment; a source that wakes on what it reads is ReadinessSource.
func ReadinessOf(i *Stores, ref v1.NodeClassReference) Readiness {
	r, st := Resolved(i, ref)
	if r != Current {
		return r
	}
	if i.overlays {
		if ev, _ := i.Evaluations.Get(ref); ev.Object.Shape != st.Derived.Shape {
			return Pending
		}
	}
	return Current
}

// ReadinessOfNodePool returns the ReadinessOf the NodePool's NodeClass, Missing for a NodePool without one.
func ReadinessOfNodePool(i *Stores, nodePool *v1.NodePool) Readiness {
	if ref := nodePool.Spec.Template.Spec.NodeClassRef; ref != nil {
		return ReadinessOf(i, *ref)
	}
	return Missing
}

// Resolved returns the ReadinessOf the NodeClass ref names without its NodeOverlays, whether the offering source
// resolved it at its current UID and generation, and its status entry, for the startup gate, which waits on the source
// and on the NodeOverlay evaluation apart. A NodeClass the source resolved at its generation, but whose instance types
// reflect an earlier one (NodeClassStatus.ObservedGeneration), is Failed, as one whose resolution failed is: the
// provider can't reflect its spec yet, and a pass skips it rather than wait on it.
func Resolved(i *Stores, ref v1.NodeClassReference) (Readiness, StatusEntry) {
	nc, ok := nodeclass.Get(i.NodeClasses, ref)
	if !ok || nc.Object == nil {
		return Missing, StatusEntry{}
	}
	st, reported := i.Statuses.Get(ref)
	switch {
	case !reported || st.Object.UID != nc.Object.GetUID() || st.Object.Generation != nc.Object.GetGeneration():
		return Pending, st
	case st.Object.Failed() || st.Object.ObservedGeneration != st.Object.Generation:
		return Failed, st
	default:
		return Current, st
	}
}

// Awaiting returns a NodePool of nodePools whose NodeClass is Pending, and whether there's one: a pass deciding across
// them waits, returning without a RequeueAfter, and wakes on ReadinessSource.
func Awaiting(i *Stores, nodePools []*v1.NodePool) (*v1.NodePool, bool) {
	for _, np := range nodePools {
		if ReadinessOfNodePool(i, np) == Pending {
			return np, true
		}
	}
	return nil, false
}

// ReadinessSource wakes on each change of what ReadinessOf reads, of any NodeClass, folded into one empty request as
// state.WakeSource folds its sources, for a controller that waits out a Pending NodeClass: each NodeClass's UID and
// generation, its status, and its NodeOverlay evaluation.
func ReadinessSource(i *Stores) source.SyncingSource {
	return state.WakeSource(nil,
		nodeclass.Source(i.NodeClasses, func(_ v1.NodeClassReference, e nodeclass.Entry) nodeClassVersion {
			if e.Object == nil {
				return nodeClassVersion{}
			}
			return nodeClassVersion{UID: string(e.Object.GetUID()), Generation: e.Object.GetGeneration()}
		}),
		i.Statuses.Source(nil), i.Evaluations.Source(nil))
}

// nodeClassVersion is what ReadinessOf reads of a NodeClass's entry: its UID and generation.
//
// +state:equal
type nodeClassVersion struct {
	UID        string
	Generation int64
}

// NodeClass returns the NodeClass's instance types as the stores hold them, as the provider reported them, without
// NodeOverlays, ordered by name, whatever its ReadinessOf. They're shared and immutable: never change one.
func NodeClass(i *Stores, ref v1.NodeClassReference) cloudprovider.InstanceTypes {
	return read(i, ref, nil)
}

// NodePool returns the NodePool's instance types: its NodeClass's as the stores hold them, ordered by name, each with
// the NodeOverlays matching the NodePool applied, resolved against the NodePool's name and template labels by weight,
// and their ReadinessOf, read first. A reader that decides on the NodeClass's current spec reads them only while
// they're Current; any other reads them as they are, an earlier generation's while the NodeClass's spec changes, and
// none for a NodeClass the source hasn't fed. An instance type no overlay adjusts is the provider's own; one an overlay
// adjusts is a copy for the read. Either is shared and immutable: never change one.
func NodePool(i *Stores, nodePool *v1.NodePool) (cloudprovider.InstanceTypes, Readiness) {
	ref := nodePool.Spec.Template.Spec.NodeClassRef
	if ref == nil {
		return nil, Missing
	}
	r := ReadinessOf(i, *ref)
	return read(i, *ref, nodePoolRequirements(nodePool)), r
}

// InstanceType returns the NodeClass's instance type named name, as the provider reported it, and whether the
// NodeClass's instance types have it. It reads the one entry, for a reader that looks up a node's instance type.
func InstanceType(i *Stores, ref v1.NodeClassReference, name string) (*cloudprovider.InstanceType, bool) {
	e, ok := i.InstanceTypes.Get(Key{NodeClass: ref, InstanceType: name})
	if !ok || e.Object == nil {
		return nil, false
	}
	return e.Object, true
}

// read returns the NodeClass's instance types, ordered by name, with the overlays nodePool meets applied, or none for a
// nil nodePool.
func read(i *Stores, ref v1.NodeClassReference, nodePool scheduling.Requirements) cloudprovider.InstanceTypes {
	var its cloudprovider.InstanceTypes
	for key, e := range byNodeClass.List(i.InstanceTypes.Reader, ref) {
		its = append(its, overlaid(i, key, e, nodePool))
	}
	// Each is of ref, so its name orders it.
	slices.SortFunc(its, func(a, b *cloudprovider.InstanceType) int { return strings.Compare(a.Name, b.Name) })
	return its
}

// overlaid returns the instance type of e with the overlays nodePool meets applied: the provider's own when none
// applies, and otherwise a copy that shares what the overlays leave as they were.
func overlaid(i *Stores, key Key, e Entry, nodePool scheduling.Requirements) *cloudprovider.InstanceType {
	it := e.Object
	if nodePool == nil || (len(e.Derived.CapacityOverlays) == 0 && e.Derived.OverlaidOfferings == 0) {
		return it
	}
	capacity := e.Derived.CapacityOverlays.For(nodePool)
	offerings := it.Offerings
	priced := false
	if e.Derived.OverlaidOfferings > 0 {
		offerings = make(cloudprovider.Offerings, len(it.Offerings))
		for n, o := range it.Offerings {
			oe, _ := i.Offerings.Get(OfferingKeyOf(key, o))
			if price, ok := oe.Derived.PriceOverlays.For(nodePool); ok {
				copied := *o
				copied.ApplyPriceOverlay(price)
				o, priced = &copied, true
			}
			offerings[n] = o
		}
	}
	if !priced {
		offerings = it.Offerings
	}
	if len(capacity) == 0 && !priced {
		return it
	}
	overlaid := &cloudprovider.InstanceType{
		Name:                   it.Name,
		Requirements:           it.Requirements,
		Offerings:              offerings,
		Capacity:               it.Capacity,
		VolumeAttachmentLimits: it.VolumeAttachmentLimits,
		DynamicResources:       it.DynamicResources,
		AttributeBindings:      it.AttributeBindings,
		Overhead:               it.Overhead,
	}
	if len(capacity) > 0 {
		overlaid.ApplyCapacityOverlay(capacity)
	}
	return overlaid
}

// equalInstanceTypes returns whether a and b are the same instance type: by what the provider reports, and not by
// what they cache about themselves, so that a publish of an instance type the provider rebuilt unchanged changes
// nothing.
func equalInstanceTypes(a, b *cloudprovider.InstanceType) bool {
	if a == b {
		return true
	}
	return a != nil && b != nil && a.Name == b.Name && a.Requirements.Equal(b.Requirements) &&
		equality.Semantic.DeepEqual(a.Capacity, b.Capacity) && equality.Semantic.DeepEqual(a.Overhead, b.Overhead) &&
		maps.Equal(a.VolumeAttachmentLimits, b.VolumeAttachmentLimits) && reflect.DeepEqual(a.DynamicResources, b.DynamicResources) &&
		reflect.DeepEqual(a.AttributeBindings, b.AttributeBindings) && slices.EqualFunc(a.Offerings, b.Offerings, equalOfferings)
}

// equalOfferings returns whether a and b are the same offering, by what the provider reports.
func equalOfferings(a, b *cloudprovider.Offering) bool {
	if a == b {
		return true
	}
	return a != nil && b != nil && a.Price == b.Price && a.Available == b.Available && a.Compatible == b.Compatible &&
		a.ReservationCapacity == b.ReservationCapacity && a.Requirements.Equal(b.Requirements) &&
		equality.Semantic.DeepEqual(a.CapacityOverride, b.CapacityOverride) && equality.Semantic.DeepEqual(a.OverheadOverride, b.OverheadOverride)
}

// Shape is what a NodePool's read of an instance type's shape reads: the provider's object, by identity, since the
// store replaces it only with one that differs, zero for an entry without one, and the capacity adjustments of the
// NodeOverlays matching it.
//
// +state:equal
type Shape struct {
	Object           uintptr
	CapacityOverlays CapacityOverlays
}

// shapeOf narrows an instance type's entry to its shape, the Shapes subset. Its offerings' terms are termsOf's.
func shapeOf(_ Key, e Entry) Shape {
	if e.Object == nil {
		return Shape{}
	}
	return Shape{Object: reflect.ValueOf(e.Object).Pointer(), CapacityOverlays: e.Derived.CapacityOverlays}
}

// OfferingTerms are what consolidation decides on about an offering: its price, with the NodeOverlays adjusting it,
// its availability and its reservation capacity. Exists is whether the entry has an offering.
//
// +state:equal
type OfferingTerms struct {
	Exists              bool
	Price               float64
	Available           bool
	ReservationCapacity int
	PriceOverlays       PriceOverlays
}

// termsOf narrows an offering's entry to its offeringTerms, the Terms subset.
func termsOf(_ OfferingKey, e OfferingEntry) OfferingTerms {
	if e.Object.Offering == nil {
		return OfferingTerms{}
	}
	return OfferingTerms{Exists: true, Price: e.Object.Price, Available: e.Object.Available, ReservationCapacity: e.Object.ReservationCapacity,
		PriceOverlays: e.Derived.PriceOverlays}
}
