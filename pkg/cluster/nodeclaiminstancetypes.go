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
	Capacity         corev1.ResourceList
	CapacityOverlays CapacityOverlays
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
	instanceType       InstanceTypeKey
	zone, capacityType string
}

// deriveInstanceTypes carries the instance types and offerings each NodeClaim reads onto its own entry, and whether its
// NodeClass is evaluated, so that its contributions to its NodePool's and its quotas' limits and its cost read its
// entry alone:
//   - each instance type's LaunchOption to the InstanceTypes of the NodeClaims whose launch options contain it
//     (launchOptionsOf), one index of launch options that the limits share;
//   - each instance type to the PricedInstanceType of the NodeClaims priced as it (pricedOfferingOf);
//   - the price adjustments of each offering an overlay prices to the PriceOverlays of the NodeClaims priced in its
//     instance type, zone and capacity type;
//   - each NodeClass's evaluated (InstanceTypes.evaluated) to the NodeClaims whose NodeClassRef names it.
//
// Each resolves in the same commit as a NodeClaim's write that moves what it reads, so a NodeClaim is never written
// without what it reads.
func (n *NodeClaims) deriveInstanceTypes(instanceTypes *InstanceTypes) {
	byLaunchOption := state.NewIndex(n.store, launchOptionsOf)
	state.Derive(instanceTypes.Reader, n.store,
		func(key InstanceTypeKey, e InstanceTypeEntry) state.GenericSelector[string] {
			if e.Object.InstanceType == nil {
				return nil
			}
			return state.Containing(byLaunchOption, key)
		},
		func(key InstanceTypeKey, e InstanceTypeEntry) state.Keyed[InstanceTypeKey, LaunchOption] {
			return state.Keyed[InstanceTypeKey, LaunchOption]{Key: key, Value: LaunchOption{Capacity: e.Object.Capacity,
				CapacityOverlays: e.Derived.CapacityOverlays}, Set: true}
		},
		func(d *NodeClaimDerived) *state.Map[InstanceTypeKey, LaunchOption] { return &d.InstanceTypes })

	byPricedInstanceType := state.NewIndex(n.store, func(_ string, e NodeClaimEntry) []InstanceTypeKey {
		if o, ok := pricedOfferingOf(e.Object); ok {
			return []InstanceTypeKey{o.instanceType}
		}
		return nil
	})
	// A NodeClaim is priced as one instance type, so one sets its PricedInstanceType, as a Value needs.
	state.Derive(instanceTypes.Reader, n.store,
		func(key InstanceTypeKey, e InstanceTypeEntry) state.GenericSelector[string] {
			if e.Object.InstanceType == nil {
				return nil
			}
			return state.Containing(byPricedInstanceType, key)
		},
		func(_ InstanceTypeKey, e InstanceTypeEntry) state.Value[SharedInstanceType] {
			return state.Value[SharedInstanceType]{V: SharedInstanceType{e.Object.InstanceType}}
		},
		func(d *NodeClaimDerived) *SharedInstanceType { return &d.PricedInstanceType })
	byOffering := state.NewIndex(n.store, func(_ string, e NodeClaimEntry) []offeringSlot {
		if o, ok := pricedOfferingOf(e.Object); ok {
			return []offeringSlot{o.slot()}
		}
		return nil
	})
	// Only an offering an overlay prices contributes, so that a NodeClaim no overlay prices holds none.
	state.Derive(instanceTypes.Offerings, n.store,
		func(key OfferingKey, e OfferingEntry) state.GenericSelector[string] {
			if e.Object.Offering == nil || len(e.Derived.PriceOverlays) == 0 {
				return nil
			}
			return state.Containing(byOffering, offeringSlot{instanceType: key.InstanceTypeKey(), zone: e.Object.Zone(),
				capacityType: e.Object.CapacityType()})
		},
		func(key OfferingKey, e OfferingEntry) state.Keyed[OfferingKey, PriceOverlays] {
			return state.Keyed[OfferingKey, PriceOverlays]{Key: key, Value: e.Derived.PriceOverlays, Set: true}
		},
		func(d *NodeClaimDerived) *state.Map[OfferingKey, PriceOverlays] { return &d.PriceOverlays })

	byNodeClass := state.NewIndex(n.store, func(_ string, e NodeClaimEntry) []v1.NodeClassReference {
		if ref := e.Object.Spec.NodeClassRef; ref != nil {
			return []v1.NodeClassReference{*ref}
		}
		return nil
	})
	// A NodeClaim has one NodeClassRef, so one NodeClass of one kind sets its NodeClassEvaluated, as a Value needs.
	for _, k := range instanceTypes.nodeClasses.kinds {
		state.Derive(k.store.Reader, n.store,
			func(name string, _ NodeClassEntry) state.GenericSelector[string] {
				return state.Containing(byNodeClass, k.ref(name))
			},
			func(_ string, e NodeClassEntry) state.Value[bool] {
				return state.Value[bool]{V: instanceTypes.evaluated(e, true)}
			},
			func(d *NodeClaimDerived) *bool { return &d.NodeClassEvaluated })
	}
}

// launchCapacity returns the capacity a NodeClaim counts against limits: its status.capacity once it has launched,
// and before then the largest capacity of each resource among the instance types it could launch as
// (launchOptionsOf), from its own entry's InstanceTypes, each with the capacity adjustments of the NodeOverlays its own
// labels meet applied, which carry its NodePool's name and template labels. It's nil while its InstanceTypes don't
// hold every one of them, which it knows from their count alone, or the NodeClaim names none, so that the NodeClaim
// counts its resources.Node alone, and what's held for it holds; only the write that completes them reads them all.
func launchCapacity(e NodeClaimEntry) corev1.ResourceList {
	if capacity := e.Object.Status.Capacity; len(capacity) > 0 {
		return capacity
	}
	keys := launchOptionsOf("", e)
	// InstanceTypes holds only launch options, each once, so it holds every one exactly when it holds as many.
	if len(keys) == 0 || e.Derived.InstanceTypes.Len() < len(keys) {
		return nil
	}
	var labels scheduling.Requirements
	capacities := make([]corev1.ResourceList, 0, len(keys))
	for _, key := range keys {
		option, ok := e.Derived.InstanceTypes.Get(key)
		if !ok {
			return nil
		}
		capacity := option.Capacity
		if len(option.CapacityOverlays) > 0 {
			if labels == nil {
				labels = scheduling.NewLabelRequirements(e.Object.Labels)
			}
			if adjusted := option.CapacityOverlays.For(labels); len(adjusted) > 0 {
				capacity = lo.Assign(capacity, adjusted)
			}
		}
		capacities = append(capacities, capacity)
	}
	return resources.MaxResources(capacities...)
}
