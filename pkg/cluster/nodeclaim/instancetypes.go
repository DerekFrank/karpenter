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
	"slices"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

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

// instanceTypesOf carries the instance types and offerings each NodeClaim's cost reads onto its own entry, and whether
// its NodeClass is evaluated, so that its cost reads its entry alone:
//   - each instance type to the PricedInstanceType of the NodeClaims priced as it (pricedOfferingOf);
//   - the price adjustments of each offering an overlay prices to the PriceOverlays of the NodeClaims priced in its
//     instance type, zone and capacity type;
//   - each NodeClass's evaluated (InstanceTypes.evaluated) to the NodeClaims whose NodeClassRef names it.
//
// Each resolves in the same commit as a NodeClaim's write that moves what it reads, so a NodeClaim is never written
// without what it reads. It returns the indexes and DerivedFields the NodeClaim store is built with.
func instanceTypesOf(instanceTypes *instancetype.Stores) []state.StoreOption {
	opts := []state.StoreOption{state.WithIndex(byPricedInstanceType), state.WithIndex(byOffering), state.WithIndex(ByNodeClass)}
	// A NodeClaim is priced as one instance type, so one sets its PricedInstanceType, as a Value needs.
	opts = append(opts, state.WithDerived(state.DerivedFieldOf[string, *v1.NodeClaim](state.EntrySubset(instanceTypes.InstanceTypes.Reader),
		func(key instancetype.Key, e instancetype.Entry) state.GenericSelector[string] {
			if e.Object.InstanceType == nil {
				return nil
			}
			return state.Containing(byPricedInstanceType, key)
		},
		func(_ instancetype.Key, e instancetype.Entry) state.Value[SharedInstanceType] {
			return state.Value[SharedInstanceType]{V: SharedInstanceType{e.Object.InstanceType}}
		},
		Fields.PricedInstanceType)))
	// Only an offering an overlay prices contributes, so that a NodeClaim no overlay prices holds none.
	opts = append(opts, state.WithDerived(state.DerivedFieldOf[string, *v1.NodeClaim](state.EntrySubset(instanceTypes.Offerings.Reader),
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
		Fields.PriceOverlays)))
	// A NodeClaim has one NodeClassRef, so one NodeClass of one kind sets its NodeClassEvaluated, as a Value needs.
	for _, k := range instanceTypes.NodeClasses.Kinds() {
		opts = append(opts, state.WithDerived(state.DerivedFieldOf[string, *v1.NodeClaim](state.EntrySubset(k.Store.Reader),
			func(name string, _ nodeclass.Entry) state.GenericSelector[string] {
				return state.Containing(ByNodeClass, k.Ref(name))
			},
			func(_ string, e nodeclass.Entry) state.Value[bool] {
				return state.Value[bool]{V: instancetype.Evaluated(instanceTypes, e)}
			},
			Fields.NodeClassEvaluated)))
	}
	return opts
}

var (
	// byPricedInstanceType indexes the NodeClaims by the instance type they're priced as.
	byPricedInstanceType = state.IndexOnSubset(objectOf, func(_ string, nc Object) []instancetype.Key {
		if o, ok := pricedOfferingOf(nc.Object); ok {
			return []instancetype.Key{o.instanceType}
		}
		return nil
	})
	// byOffering indexes the NodeClaims by what the offerings that may price them share with them.
	byOffering = state.IndexOnSubset(objectOf, func(_ string, nc Object) []offeringSlot {
		if o, ok := pricedOfferingOf(nc.Object); ok {
			return []offeringSlot{o.slot()}
		}
		return nil
	})
	// ByNodeClass indexes the NodeClaims by their NodeClassRef, which a NodeClass's controllers map its changes to its
	// NodeClaims through, with each kind's Ref of its name.
	ByNodeClass = state.IndexOnSubset(objectOf, func(_ string, nc Object) []v1.NodeClassReference {
		if ref := nc.Object.Spec.NodeClassRef; ref != nil {
			return []v1.NodeClassReference{*ref}
		}
		return nil
	})
)

// SameRequirements returns whether a NodeClaim's spec.requirements are the same as another's, by their keys,
// operators, values and minValues, in order, which costs less than a semantic compare of many values: at once for the
// same slice.
func SameRequirements(a, b []v1.NodeSelectorRequirementWithMinValues) bool {
	if len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0]) {
		return true
	}
	return slices.EqualFunc(a, b, func(a, b v1.NodeSelectorRequirementWithMinValues) bool {
		return a.Key == b.Key && a.Operator == b.Operator && slices.Equal(a.Values, b.Values) &&
			(a.MinValues == b.MinValues || (a.MinValues != nil && b.MinValues != nil && *a.MinValues == *b.MinValues))
	})
}
