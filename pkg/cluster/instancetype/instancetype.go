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
	"cmp"
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
)

// Key identifies one of a NodeClass's instance types.
type Key struct {
	NodeClass v1.NodeClassReference
	Name      string
}

// OfferingKey identifies one offering of a NodeClass's instance type: its requirements, such as its zone, capacity type
// and reservation, as their string.
type OfferingKey struct {
	NodeClass    v1.NodeClassReference
	InstanceType string
	Offering     string
}

// InstanceTypeKey is the key of the instance type the offering is of.
func (k OfferingKey) InstanceTypeKey() Key {
	return Key{NodeClass: k.NodeClass, Name: k.InstanceType}
}

// OfferingKeyOf is the key of the offering o of the instance type key names.
func OfferingKeyOf(key Key, o *cloudprovider.Offering) OfferingKey {
	return OfferingKey{NodeClass: key.NodeClass, InstanceType: key.Name, Offering: o.Requirements.String()}
}

// Object is one of a NodeClass's instance types as the provider reported it, with its offerings, and the
// generation of the NodeClass it was published from, as a Kubernetes object carries its metadata.generation. The
// instance type is the provider's, shared and immutable: never change it.
type Object struct {
	*cloudprovider.InstanceType
	Generation int64
}

// Offering is one offering of a NodeClass's instance type as the provider reported it, and the generation of the
// NodeClass it was published from. The offering is the provider's, shared and immutable: never change it.
type Offering struct {
	*cloudprovider.Offering
	Generation int64
}

// Derived are the fields derived about an instance type.
type Derived struct {
	// CapacityOverlays are the capacity adjustments of the NodeOverlays matching the instance type, highest weight
	// first, from the NodeOverlay evaluation's adjustments. A NodePool's read resolves them against the NodePool.
	CapacityOverlays CapacityOverlays // bounded: NodeOverlays matching the instance type
	// OverlaidOfferings counts the instance type's offerings that have price adjustments, from the Offerings store, so
	// that a read of an instance type no offering of which an overlay prices reads none of its offerings.
	OverlaidOfferings int
}

// OfferingDerived are the fields derived about an offering.
type OfferingDerived struct {
	// PriceOverlays are the price adjustments of the NodeOverlays matching the offering, highest weight first, from the
	// NodeOverlay evaluation's adjustments. A NodePool's read resolves them against the NodePool (PriceFor).
	PriceOverlays PriceOverlays // bounded: NodeOverlays matching the offering
}

// Entry is an instance type's entry.
type Entry = state.Entry[Object, Derived]

// OfferingEntry is an offering's entry.
type OfferingEntry = state.Entry[Offering, OfferingDerived]

// Index is an index of the instance types.
type Index[V comparable] = state.Index[Key, Object, Derived, V]

// OfferingIndex is an index of the offerings.
type OfferingIndex[V comparable] = state.Index[OfferingKey, Offering, OfferingDerived, V]

type instanceTypeStore = state.Store[Key, Object, Derived]

type offeringStore = state.Store[OfferingKey, Offering, OfferingDerived]

// Store is the provider's instance types, by NodeClass and name, and their offerings, by NodeClass, instance
// type and offering: flat synthetic stores, which the instance type feed publishes entry by entry and is the only
// writer of. A NodeClass's entries drop when the provider stops reporting them, the NodeClass goes, or no NodePool
// references it. Its Reader reads the instance types; Offerings reads the offerings. A NodePool's instance types, with
// its NodeOverlays applied, are NodePool's.
type Store struct {
	state.Reader[Key, Object, Derived]
	// Offerings reads the offerings.
	Offerings state.Reader[OfferingKey, Offering, OfferingDerived]
	// Shapes is the Tile of each instance type's shape, for a source that wakes on what a NodePool's read of it reads,
	// such as the provisioner's and deletion cost's. Its offerings' terms are Terms.
	Shapes *state.Tile[Key, Object, Derived, state.Semantic]
	// Terms is the Tile of each offering's terms, its price, availability, reservation capacity and the NodeOverlays
	// pricing it, for a source that wakes on them, such as consolidation's.
	Terms *state.Tile[OfferingKey, Offering, OfferingDerived, state.Semantic]

	store     *instanceTypeStore
	offerings *offeringStore
	// byNodeClass indexes the instance types by their NodeClass, ordered by name, so that a read of a NodeClass's or a
	// NodePool's instance types, on every disruption and provisioning pass, doesn't sort them. A publish finds an
	// instance type's offering entries through its stored object's offerings, which are the ones the feed fed with it.
	byNodeClass *Index[v1.NodeClassReference]
	nodeClasses *nodeclass.Store
	// overlays is the NodeOverlay feature gate, read once in cluster.New, which makes a NodePool's instance types wait
	// for its NodeClass's NodeOverlays to be evaluated.
	overlays bool
}

func New(ctx context.Context, nodeClasses *nodeclass.Store) *Store {
	// publish feeds the object it holds again for an equal instance type or offering, so identity is equality; a
	// DeepEqual would walk the provider's Requirements while another publish of the same shared values prints them.
	store := state.NewStore[Key, Object, Derived](
		state.WithEqual(func(a, b Object) bool { return a == b }))
	offerings := state.NewStore[OfferingKey, Offering, OfferingDerived](
		state.WithEqual(func(a, b Offering) bool { return a == b }))
	i := &Store{
		Reader:    store.Reader,
		Offerings: offerings.Reader,
		Shapes:    state.SemanticTileOf(store.Reader, shapeOf),
		Terms:     state.SemanticTileOf(offerings.Reader, termsOf),
		store:     store,
		offerings: offerings,
		// An entry the adjustments' Derivations keep without an object, for an instance type the provider no longer
		// reports, isn't indexed.
		byNodeClass: state.NewOrderedIndex(store, func(k Key, e Entry) []v1.NodeClassReference {
			if e.Object.InstanceType == nil {
				return nil
			}
			return []v1.NodeClassReference{k.NodeClass}
		}, compareInstanceTypeKeys),
		nodeClasses: nodeClasses,
		overlays:    options.FromContext(ctx).FeatureGates.NodeOverlay,
	}
	// An offering with price adjustments counts on its instance type, so that a read knows to read its offerings.
	state.DeriveFrom(state.EntryTile(offerings.Reader), store,
		func(k OfferingKey, e OfferingEntry) Key {
			if e.Object.Offering == nil || len(e.Derived.PriceOverlays) == 0 {
				return Key{}
			}
			return k.InstanceTypeKey()
		},
		func(OfferingKey, OfferingEntry) state.Count { return 1 },
		func(f *Derived) *int { return &f.OverlaidOfferings })
	return i
}

// Synced returns whether the NodeClass's instance types are published for its current generation, so that a read of
// them reflects its spec. It's checked on every read: a NodeClass falls out of sync each time its spec changes, until
// the feed publishes its new generation.
func (i *Store) Synced(ref v1.NodeClassReference) bool {
	e, ok := i.nodeClasses.Get(ref, client.UnsafeDisableDeepCopy)
	return ok && nodeclass.Published(e)
}

// NodeClass returns the NodeClass's instance types, as the provider reported them, without NodeOverlays, ordered by
// name, and whether they're synced. They're shared and immutable: never change one.
func (i *Store) NodeClass(ref v1.NodeClassReference) (cloudprovider.InstanceTypes, bool) {
	if !i.Synced(ref) {
		return nil, false
	}
	return i.read(ref, nil), true
}

// NodePool returns the NodePool's instance types: its NodeClass's, ordered by name, each with the NodeOverlays matching
// the NodePool applied, resolved against the NodePool's name and template labels by weight. ok is false while the
// NodePool isn't synced: its NodeClass's instance types aren't published for its current generation, or, with the
// NodeOverlay feature gate, its NodeClass's NodeOverlays aren't evaluated at its published generation yet. An instance type no overlay adjusts is
// the provider's own; one an overlay adjusts is a copy for the read. Either is shared and immutable: never change one.
func (i *Store) NodePool(nodePool *v1.NodePool) (cloudprovider.InstanceTypes, bool) {
	ref := nodePool.Spec.Template.Spec.NodeClassRef
	if ref == nil {
		return nil, false
	}
	if !i.evaluated(i.nodeClasses.Get(*ref, client.UnsafeDisableDeepCopy)) {
		return nil, false
	}
	return i.read(*ref, nodePoolRequirements(nodePool)), true
}

// evaluated returns whether the NodeClass of e, which the store held if ok, has its instance types published for its
// current generation and, with the NodeOverlay feature gate, its NodeOverlays evaluated at that generation: whether its
// instance types, with the overlays applied, reflect its spec.
func (i *Store) evaluated(e nodeclass.Entry, ok bool) bool {
	return ok && nodeclass.Published(e) && (!i.overlays || nodeclass.ProgressOf(e).OverlaysEvaluated == nodeclass.ProgressOf(e).Published)
}

// Evaluated returns whether the NodeClass of e, an entry of the NodeClass stores, has its instance types published for
// its current generation and, with the NodeOverlay feature gate, its NodeOverlays evaluated at that generation, as a
// NodePool's read waits for.
func (i *Store) Evaluated(e nodeclass.Entry) bool { return i.evaluated(e, true) }

// DeriveOverlays carries the NodeOverlays' adjustments onto the entries' fields: capacity, by instance type, onto
// Derived.CapacityOverlays, and price, by offering, onto OfferingDerived.PriceOverlays, each with a one-key Derivation
// from the synthetic store of the adjustments (nodeoverlay.Adjustments), keyed as the entries are.
func (i *Store) DeriveOverlays(capacity state.Reader[Key, CapacityOverlays, struct{}], price state.Reader[OfferingKey, PriceOverlays, struct{}]) {
	state.DeriveFrom(state.EntryTile(capacity), i.store,
		func(k Key, _ state.Entry[CapacityOverlays, struct{}]) Key { return k },
		func(_ Key, e state.Entry[CapacityOverlays, struct{}]) state.Value[CapacityOverlays] {
			return state.Value[CapacityOverlays]{V: e.Object}
		},
		func(f *Derived) *CapacityOverlays { return &f.CapacityOverlays })
	state.DeriveFrom(state.EntryTile(price), i.offerings,
		func(k OfferingKey, _ state.Entry[PriceOverlays, struct{}]) OfferingKey { return k },
		func(_ OfferingKey, e state.Entry[PriceOverlays, struct{}]) state.Value[PriceOverlays] {
			return state.Value[PriceOverlays]{V: e.Object}
		},
		func(f *OfferingDerived) *PriceOverlays { return &f.PriceOverlays })
}

// Close closes the instance type and offering stores.
func (i *Store) Close() {
	i.store.Close()
	i.offerings.Close()
}

// FeedStatus returns where the instance type feed stands on the NodePool's NodeClass (FeedStatusOf), FeedMissing for a
// NodePool without one. A pass that decides across NodePools waits while one it would decide on is FeedPending, and
// skips one that's FeedFailed or FeedMissing, so that one broken NodeClass can't block every NodePool.
func (i *Store) FeedStatus(nodePool *v1.NodePool) nodeclass.FeedStatus {
	ref := nodePool.Spec.Template.Spec.NodeClassRef
	if ref == nil {
		return nodeclass.FeedMissing
	}
	return nodeclass.FeedStatusOf(i.nodeClasses.Get(*ref, client.UnsafeDisableDeepCopy))
}

// Pending returns a NodePool of nodePools whose NodeClass is FeedPending, and whether there's one: a pass deciding
// across them waits, returning without a RequeueAfter, and wakes on NodeClasses.Source(FeedInputs).
func (i *Store) Pending(nodePools []*v1.NodePool) (*v1.NodePool, bool) {
	for _, np := range nodePools {
		if i.FeedStatus(np) == nodeclass.FeedPending {
			return np, true
		}
	}
	return nil, false
}

// InstanceType returns the NodeClass's instance type named name, as the provider reported it, and whether the
// NodeClass's instance types have it. It reads the one entry, for a reader that looks up a node's instance type.
func (i *Store) InstanceType(ref v1.NodeClassReference, name string) (*cloudprovider.InstanceType, bool) {
	e, ok := i.Get(Key{NodeClass: ref, Name: name}, client.UnsafeDisableDeepCopy)
	if !ok || e.Object.InstanceType == nil {
		return nil, false
	}
	return e.Object.InstanceType, true
}

// read returns the NodeClass's instance types, ordered by name, with the overlays nodePool meets applied, or none for a
// nil nodePool.
func (i *Store) read(ref v1.NodeClassReference, nodePool scheduling.Requirements) cloudprovider.InstanceTypes {
	var its cloudprovider.InstanceTypes
	// The index orders the keys by name.
	for key, e := range i.byNodeClass.List(ref, client.UnsafeDisableDeepCopy) {
		its = append(its, i.overlaid(key, e, nodePool))
	}
	return its
}

// compareInstanceTypeKeys orders instance type keys by name, then by NodeClass.
func compareInstanceTypeKeys(a, b Key) int {
	return cmp.Or(strings.Compare(a.Name, b.Name), strings.Compare(a.NodeClass.Group, b.NodeClass.Group),
		strings.Compare(a.NodeClass.Kind, b.NodeClass.Kind), strings.Compare(a.NodeClass.Name, b.NodeClass.Name))
}

// overlaid returns the instance type of e with the overlays nodePool meets applied: the provider's own when none
// applies, and otherwise a copy that shares what the overlays leave as they were.
func (i *Store) overlaid(key Key, e Entry, nodePool scheduling.Requirements) *cloudprovider.InstanceType {
	it := e.Object.InstanceType
	if nodePool == nil || (len(e.Derived.CapacityOverlays) == 0 && e.Derived.OverlaidOfferings == 0) {
		return it
	}
	capacity := e.Derived.CapacityOverlays.For(nodePool)
	offerings := it.Offerings
	priced := false
	if e.Derived.OverlaidOfferings > 0 {
		offerings = make(cloudprovider.Offerings, len(it.Offerings))
		for n, o := range it.Offerings {
			oe, _ := i.offerings.Get(OfferingKeyOf(key, o), client.UnsafeDisableDeepCopy)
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

// instanceTypeShape is what a NodePool's read of an instance type's shape reads: the provider's object, by identity,
// since the feed replaces it only with one that differs, and the capacity adjustments of the NodeOverlays matching it.
type instanceTypeShape struct {
	Object           uintptr
	CapacityOverlays CapacityOverlays
}

// shapeOf narrows an instance type's entry to its shape, the Shapes tile. Its offerings' terms are termsOf's.
func shapeOf(_ Key, e Entry) any {
	if e.Object.InstanceType == nil {
		return nil
	}
	return instanceTypeShape{Object: reflect.ValueOf(e.Object.InstanceType).Pointer(), CapacityOverlays: e.Derived.CapacityOverlays}
}

// offeringTerms are what consolidation decides on about an offering: its price, with the NodeOverlays adjusting it,
// its availability and its reservation capacity.
type offeringTerms struct {
	Price               float64
	Available           bool
	ReservationCapacity int
	PriceOverlays       PriceOverlays
}

// termsOf narrows an offering's entry to its offeringTerms, the Terms tile.
func termsOf(_ OfferingKey, e OfferingEntry) any {
	if e.Object.Offering == nil {
		return nil
	}
	return offeringTerms{Price: e.Object.Price, Available: e.Object.Available, ReservationCapacity: e.Object.ReservationCapacity,
		PriceOverlays: e.Derived.PriceOverlays}
}
