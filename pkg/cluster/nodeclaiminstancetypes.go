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
	"maps"
	"slices"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// LaunchOption is an instance type a NodeClaim in flight could launch as, as its limits read it: the instance type's
// capacity, the provider's, shared and never changed, and the capacity adjustments of the NodeOverlays matching it.
type LaunchOption struct {
	Capacity         corev1.ResourceList           // bounded: resource names
	CapacityOverlays instancetype.CapacityOverlays // bounded: NodeOverlays
}

// Equal compares the capacities, by reference and then semantically, and the overlays, so that a republish that
// changes only an instance type's prices, which rebuilds its capacity unchanged, writes no NodeClaim.
func (o LaunchOption) Equal(x LaunchOption) bool {
	return (same(o.Capacity, x.Capacity) || equality.Semantic.DeepEqual(o.Capacity, x.Capacity)) &&
		o.CapacityOverlays.Equal(x.CapacityOverlays)
}

// SharedInstanceType is an instance type as the provider reported it, shared and never changed, compared by reference,
// since a publish keeps the one it holds for an equal instance type.
type SharedInstanceType struct{ *cloudprovider.InstanceType }

// Equal compares the instance types by reference.
func (t SharedInstanceType) Equal(o SharedInstanceType) bool { return t.InstanceType == o.InstanceType }

// offeringSlot is what an offering a NodeClaim is priced by shares with the NodeClaim: its instance type, zone and
// capacity type. A NodeClaim of a reservation is priced by its reservation's among those (pricedOffering.offering).
type offeringSlot struct {
	instanceType       instancetype.Key
	zone, capacityType string
}

// deriveInstanceTypes carries the instance types and offerings each NodeClaim reads onto its own entry, and whether its
// NodeClass is evaluated, so that its contributions to its NodePool's and its quotas' limits and its cost read its
// entry alone:
//   - each instance type's LaunchOption to the InstanceTypes of the NodeClaims whose launch options contain it
//     (launchOptionsInputs.options), one index of launch options that the limits share, which maps a NodeClaim's
//     options only when what decides them changes;
//   - each instance type to the PricedInstanceType of the NodeClaims priced as it (pricedOfferingOf);
//   - the price adjustments of each offering an overlay prices to the PriceOverlays of the NodeClaims priced in its
//     instance type, zone and capacity type;
//   - each NodeClass's evaluated (InstanceTypes.evaluated) to the NodeClaims whose NodeClassRef names it.
//
// Each resolves in the same commit as a NodeClaim's write that moves what it reads, so a NodeClaim is never written
// without what it reads.
func (n *NodeClaims) deriveInstanceTypes(instanceTypes *instancetype.Store, nodeClasses *nodeclass.Store) {
	byLaunchOption := state.NewIndexFrom(n.store, state.TileOf(n.Reader, launchOptionsInputsOf),
		func(_ string, l launchOptionsInputs) []instancetype.Key { return l.options() })
	state.DeriveFrom(state.EntryTile(instanceTypes.Reader), n.store,
		func(key instancetype.Key, e instancetype.Entry) state.GenericSelector[string] {
			if e.Object.InstanceType == nil {
				return nil
			}
			return state.Containing(byLaunchOption, key)
		},
		func(key instancetype.Key, e instancetype.Entry) state.Keyed[instancetype.Key, LaunchOption] {
			return state.Keyed[instancetype.Key, LaunchOption]{Key: key, Value: LaunchOption{Capacity: e.Object.Capacity,
				CapacityOverlays: e.Derived.CapacityOverlays}, Set: true}
		},
		func(d *NodeClaimDerived) *state.Map[instancetype.Key, LaunchOption] { return &d.InstanceTypes })

	byPricedInstanceType := state.NewIndexFrom(n.store, n.objects, func(_ string, nc state.Object[*v1.NodeClaim]) []instancetype.Key {
		if o, ok := pricedOfferingOf(nc.Object); ok {
			return []instancetype.Key{o.instanceType}
		}
		return nil
	})
	// A NodeClaim is priced as one instance type, so one sets its PricedInstanceType, as a Value needs.
	state.DeriveFrom(state.EntryTile(instanceTypes.Reader), n.store,
		func(key instancetype.Key, e instancetype.Entry) state.GenericSelector[string] {
			if e.Object.InstanceType == nil {
				return nil
			}
			return state.Containing(byPricedInstanceType, key)
		},
		func(_ instancetype.Key, e instancetype.Entry) state.Value[SharedInstanceType] {
			return state.Value[SharedInstanceType]{V: SharedInstanceType{e.Object.InstanceType}}
		},
		func(d *NodeClaimDerived) *SharedInstanceType { return &d.PricedInstanceType })
	byOffering := state.NewIndexFrom(n.store, n.objects, func(_ string, nc state.Object[*v1.NodeClaim]) []offeringSlot {
		if o, ok := pricedOfferingOf(nc.Object); ok {
			return []offeringSlot{o.slot()}
		}
		return nil
	})
	// Only an offering an overlay prices contributes, so that a NodeClaim no overlay prices holds none.
	state.DeriveFrom(state.EntryTile(instanceTypes.Offerings), n.store,
		func(key instancetype.OfferingKey, e instancetype.OfferingEntry) state.GenericSelector[string] {
			if e.Object.Offering == nil || len(e.Derived.PriceOverlays) == 0 {
				return nil
			}
			return state.Containing(byOffering, offeringSlot{instanceType: key.InstanceTypeKey(), zone: e.Object.Zone(),
				capacityType: e.Object.CapacityType()})
		},
		func(key instancetype.OfferingKey, e instancetype.OfferingEntry) state.Keyed[instancetype.OfferingKey, instancetype.PriceOverlays] {
			return state.Keyed[instancetype.OfferingKey, instancetype.PriceOverlays]{Key: key, Value: e.Derived.PriceOverlays, Set: true}
		},
		func(d *NodeClaimDerived) *state.Map[instancetype.OfferingKey, instancetype.PriceOverlays] {
			return &d.PriceOverlays
		})

	byNodeClass := state.NewIndexFrom(n.store, n.objects, func(_ string, nc state.Object[*v1.NodeClaim]) []v1.NodeClassReference {
		if ref := nc.Object.Spec.NodeClassRef; ref != nil {
			return []v1.NodeClassReference{*ref}
		}
		return nil
	})
	// A NodeClaim has one NodeClassRef, so one NodeClass of one kind sets its NodeClassEvaluated, as a Value needs.
	for _, k := range nodeClasses.Kinds() {
		state.DeriveFrom(state.EntryTile(k.Reader), n.store,
			func(name string, _ nodeclass.Entry) state.GenericSelector[string] {
				return state.Containing(byNodeClass, k.Ref(name))
			},
			func(_ string, e nodeclass.Entry) state.Value[bool] {
				return state.Value[bool]{V: instanceTypes.Evaluated(e)}
			},
			func(d *NodeClaimDerived) *bool { return &d.NodeClassEvaluated })
	}
}

// launchCapacity returns the capacity a NodeClaim counts against limits: its status.capacity once it has launched,
// and before then its own entry's LaunchCapacity, the largest capacity it could launch with (launchInputs.capacity),
// nil until its InstanceTypes hold every one of its launch options, so that the NodeClaim counts its resources.Node
// alone, and what's held for it holds.
func launchCapacity(e NodeClaimEntry) corev1.ResourceList {
	if capacity := e.Object.Status.Capacity; len(capacity) > 0 {
		return capacity
	}
	return corev1.ResourceList(e.Derived.LaunchCapacity)
}

// launchOptionsInputs is the tile of a NodeClaim that decides its launch options (options): whether it has launched or
// is deleting, its NodeClass and its requirements. A NodeClaim's spec.requirements are immutable, so a write that
// leaves its launch options, such as a status patch or a Derivation's write of its Derived, compares them and maps
// none.
type launchOptionsInputs struct {
	launched, deleting bool
	// nodeClass and requirements are the NodeClaim's, the store's own, read-only.
	nodeClass    *v1.NodeClassReference
	requirements []v1.NodeSelectorRequirementWithMinValues
}

func launchOptionsInputsOf(_ string, e NodeClaimEntry) launchOptionsInputs {
	return launchOptionsInputs{
		launched:     len(e.Object.Status.Capacity) > 0,
		deleting:     nodeClaimDeleting(e.Object),
		nodeClass:    e.Object.Spec.NodeClassRef,
		requirements: e.Object.Spec.Requirements,
	}
}

// Equal compares the inputs, the requirements by identity and then by their keys, operators and values, which costs
// less than the options of them.
func (l launchOptionsInputs) Equal(o launchOptionsInputs) bool {
	return l.launched == o.launched && l.deleting == o.deleting &&
		(l.nodeClass == o.nodeClass || (l.nodeClass != nil && o.nodeClass != nil && *l.nodeClass == *o.nodeClass)) &&
		sameRequirements(l.requirements, o.requirements)
}

// launchInputs is the tile of a NodeClaim its LaunchCapacity reads: what decides its launch options, its labels, which
// decide the NodeOverlays that adjust their capacities, and its InstanceTypes. A change of the NodeClaim that leaves
// them as they were, such as a status patch of a condition, computes no capacity.
type launchInputs struct {
	launchOptionsInputs
	// labels are the NodeClaim's, the store's own, read-only.
	labels        map[string]string
	instanceTypes state.Map[instancetype.Key, LaunchOption]
}

func launchInputsOf(name string, e NodeClaimEntry) launchInputs {
	return launchInputs{
		launchOptionsInputs: launchOptionsInputsOf(name, e),
		labels:              e.Object.Labels,
		instanceTypes:       e.Derived.InstanceTypes,
	}
}

// Equal compares the inputs, which costs less than the capacity of them: the InstanceTypes by their entries, which a
// write that moves none keeps as they were.
func (l launchInputs) Equal(o launchInputs) bool {
	return l.launchOptionsInputs.Equal(o.launchOptionsInputs) &&
		maps.Equal(l.labels, o.labels) &&
		l.instanceTypes.Equal(o.instanceTypes, LaunchOption.Equal)
}

// options returns the instance types an in-flight NodeClaim could launch as: those of its NodeClass its
// spec.requirements name, In. It's none for a NodeClaim that has launched capacity, is deleting or has no NodeClass,
// or whose requirements don't name its instance types, such as one whose provider picks them.
func (l launchOptionsInputs) options() []instancetype.Key {
	if l.launched || l.deleting || l.nodeClass == nil {
		return nil
	}
	// A NodeClaim's requirements name its instance types in one In, which a scheduling pass writes in an order its
	// patches keep: read it as written, rather than as a set sorted, which costs a write of a NodeClaim of many launch
	// options more than the rest of it. It may name one twice, which the index and capacity drop.
	if named := lo.Filter(l.requirements, func(r v1.NodeSelectorRequirementWithMinValues, _ int) bool {
		return r.Key == corev1.LabelInstanceTypeStable
	}); len(named) == 1 && named[0].Operator == corev1.NodeSelectorOpIn {
		return lo.Map(named[0].Values, func(name string, _ int) instancetype.Key {
			return instancetype.Key{NodeClass: *l.nodeClass, Name: name}
		})
	}
	requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(l.requirements...)
	if !requirements.Has(corev1.LabelInstanceTypeStable) {
		return nil
	}
	named := requirements.Get(corev1.LabelInstanceTypeStable)
	if named.Operator() != corev1.NodeSelectorOpIn {
		return nil
	}
	// Sorted, since a set's values come in no order: an unchanged set, as on a status Patch, then compares equal to the
	// keys the index holds it under, and the index has no work.
	names := named.Values()
	slices.Sort(names)
	return lo.Map(names, func(name string, _ int) instancetype.Key {
		return instancetype.Key{NodeClass: *l.nodeClass, Name: name}
	})
}

// capacity returns the largest capacity of each resource among the instance types an in-flight NodeClaim could launch
// as (options), from its InstanceTypes, each with the capacity adjustments of the NodeOverlays its labels meet
// applied, which carry its NodePool's name and template labels. It's nil while its InstanceTypes don't hold every one
// of them, which it knows from their count alone, or it names none.
func (l launchInputs) capacity() corev1.ResourceList {
	keys := lo.Uniq(l.options())
	// InstanceTypes holds only launch options, each once, so it holds every one exactly when it holds as many.
	if len(keys) == 0 || l.instanceTypes.Len() < len(keys) {
		return nil
	}
	var labels scheduling.Requirements
	capacities := make([]corev1.ResourceList, 0, len(keys))
	for _, key := range keys {
		option, ok := l.instanceTypes.Get(key)
		if !ok {
			return nil
		}
		capacity := option.Capacity
		if len(option.CapacityOverlays) > 0 {
			if labels == nil {
				labels = scheduling.NewLabelRequirements(l.labels)
			}
			if adjusted := option.CapacityOverlays.For(labels); len(adjusted) > 0 {
				capacity = lo.Assign(capacity, adjusted)
			}
		}
		capacities = append(capacities, capacity)
	}
	return resources.MaxResources(capacities...)
}

// deriveLaunchCapacity keeps each in-flight NodeClaim's LaunchCapacity (launchInputs.capacity) onto its own entry, once
// per change of what it reads (launchInputs), so that its NodePool's and its quotas' usage share it, and a status patch,
// such as a condition's heartbeat, computes none: one contributor per key, the NodeClaim itself. A NodeClaim that holds
// no launch option, such as one that has launched, contributes nothing.
func (n *NodeClaims) deriveLaunchCapacity() {
	state.DeriveFrom(state.TileOf(n.Reader, launchInputsOf), n.store,
		func(name string, l launchInputs) string {
			if l.launched || l.deleting || l.instanceTypes.Len() == 0 {
				return ""
			}
			return name
		},
		func(_ string, t launchInputs) state.Value[resources.Resources] {
			return state.Value[resources.Resources]{V: resources.Resources(t.capacity())}
		},
		func(d *NodeClaimDerived) *resources.Resources { return &d.LaunchCapacity })
}

// sameRequirements returns whether a NodeClaim's spec.requirements are the same as another's, by their keys,
// operators, values and minValues, in order, which costs less than a semantic compare of many values: at once for the
// same slice.
func sameRequirements(a, b []v1.NodeSelectorRequirementWithMinValues) bool {
	if len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0]) {
		return true
	}
	return slices.EqualFunc(a, b, func(a, b v1.NodeSelectorRequirementWithMinValues) bool {
		return a.Key == b.Key && a.Operator == b.Operator && slices.Equal(a.Values, b.Values) &&
			(a.MinValues == b.MinValues || (a.MinValues != nil && b.MinValues != nil && *a.MinValues == *b.MinValues))
	})
}
