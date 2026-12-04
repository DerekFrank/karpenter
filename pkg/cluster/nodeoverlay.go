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
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
)

// CapacityAdjustment is a NodeOverlay's capacity for an instance type. It applies to a NodePool whose name and
// template labels meet Condition; the nodeoverlay controller matched the rest of the overlay's requirements against the
// instance type.
type CapacityAdjustment struct {
	Overlay   string
	Weight    int32
	Condition scheduling.Requirements
	Capacity  corev1.ResourceList
}

// PriceAdjustment is a NodeOverlay's price for an offering, applied as a CapacityAdjustment is.
type PriceAdjustment struct {
	Overlay   string
	Weight    int32
	Condition scheduling.Requirements
	// Price is the overlay's price or price adjustment, as cloudprovider.AdjustedPrice reads it.
	Price string
}

// CapacityOverlays are the capacity adjustments of the NodeOverlays matching an instance type, highest weight first.
type CapacityOverlays []CapacityAdjustment

// PriceOverlays are the price adjustments of the NodeOverlays matching an offering, highest weight first.
type PriceOverlays []PriceAdjustment

// Equal compares the adjustments by what the overlays say, and not by what their requirements cache.
func (c CapacityOverlays) Equal(o CapacityOverlays) bool {
	return slices.EqualFunc(c, o, func(x, y CapacityAdjustment) bool {
		return x.Overlay == y.Overlay && x.Weight == y.Weight && x.Condition.Equal(y.Condition) && equality.Semantic.DeepEqual(x.Capacity, y.Capacity)
	})
}

// Equal compares the adjustments by what the overlays say, and not by what their requirements cache.
func (p PriceOverlays) Equal(o PriceOverlays) bool {
	return slices.EqualFunc(p, o, func(x, y PriceAdjustment) bool {
		return x.Overlay == y.Overlay && x.Weight == y.Weight && x.Condition.Equal(y.Condition) && x.Price == y.Price
	})
}

// For resolves the capacity adjustments for a NodePool, by its nodePoolRequirements: each resource from the highest
// weight adjustment whose condition the NodePool meets.
func (c CapacityOverlays) For(nodePool scheduling.Requirements) corev1.ResourceList {
	var capacity corev1.ResourceList
	for _, a := range c {
		if !nodePool.IsCompatible(a.Condition) {
			continue
		}
		for name, q := range a.Capacity {
			if _, ok := capacity[name]; ok {
				continue
			}
			if capacity == nil {
				capacity = corev1.ResourceList{}
			}
			capacity[name] = q
		}
	}
	return capacity
}

// For resolves the price adjustments for a NodePool, by its nodePoolRequirements, or for a NodeClaim, by its labels:
// the highest weight adjustment whose condition they meet.
func (p PriceOverlays) For(nodePool scheduling.Requirements) (string, bool) {
	for _, a := range p {
		if nodePool.IsCompatible(a.Condition) {
			return a.Price, true
		}
	}
	return "", false
}

// nodePoolRequirements are the requirements a NodePool puts on its nodes that a NodeOverlay's condition selects on:
// its name and its template labels.
func nodePoolRequirements(nodePool *v1.NodePool) scheduling.Requirements {
	reqs := scheduling.NewRequirements(scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, nodePool.Name))
	reqs.Add(scheduling.NewLabelRequirements(nodePool.Spec.Template.Labels).Values()...)
	return reqs
}

// NodeOverlayEntry is a NodeOverlay's entry.
type NodeOverlayEntry = state.Entry[*v1alpha1.NodeOverlay, struct{}, struct{}]

// NodeOverlays are the NodeOverlays, an object store by name, which follows them with the NodeOverlay feature gate.
type NodeOverlays struct {
	state.Reader[string, *v1alpha1.NodeOverlay, struct{}, struct{}]
	store *state.Store[string, *v1alpha1.NodeOverlay, struct{}, struct{}]
}

func newNodeOverlays(from state.Newest) *NodeOverlays {
	store := state.NewObjectStore[string, *v1alpha1.NodeOverlay, struct{}, struct{}](from)
	return &NodeOverlays{Reader: store.Reader, store: store}
}

// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, and of each
// NodeClass's overlay evaluation, for the nodeoverlay controller, their one writer. The adjustments are synthetic
// stores keyed as the instance types and offerings are, by NodeClass and name, which one-key Derives carry onto those
// entries' CapacityOverlays and PriceOverlays.
type Adjustments struct {
	capacity    *state.Store[InstanceTypeKey, CapacityOverlays, struct{}, struct{}]
	price       *state.Store[OfferingKey, PriceOverlays, struct{}, struct{}]
	nodeClasses *NodeClasses
}

func newAdjustments(instanceTypes *InstanceTypes, nodeClasses *NodeClasses) *Adjustments {
	a := &Adjustments{
		capacity:    state.NewStore[InstanceTypeKey, CapacityOverlays, struct{}, struct{}](),
		price:       state.NewStore[OfferingKey, PriceOverlays, struct{}, struct{}](),
		nodeClasses: nodeClasses,
	}
	state.Derive(a.capacity.Reader, instanceTypes.store,
		func(k InstanceTypeKey, _ state.Entry[CapacityOverlays, struct{}, struct{}]) InstanceTypeKey { return k },
		func(_ InstanceTypeKey, e state.Entry[CapacityOverlays, struct{}, struct{}]) state.Value[CapacityOverlays] {
			return state.Value[CapacityOverlays]{V: e.Object}
		},
		func(f *InstanceTypeDerived) *CapacityOverlays { return &f.CapacityOverlays })
	state.Derive(a.price.Reader, instanceTypes.offerings,
		func(k OfferingKey, _ state.Entry[PriceOverlays, struct{}, struct{}]) OfferingKey { return k },
		func(_ OfferingKey, e state.Entry[PriceOverlays, struct{}, struct{}]) state.Value[PriceOverlays] {
			return state.Value[PriceOverlays]{V: e.Object}
		},
		func(f *OfferingDerived) *PriceOverlays { return &f.PriceOverlays })
	return a
}

// Publish makes capacity and price the adjustments of every instance type and offering, entry by entry: it feeds each
// adjustment that changed, then drops each it no longer has. It then records, on each NodeClass's entry, the published
// generation evaluated holds for it, the one whose instance types the controller matched the overlays against, or
// zero for one it didn't evaluate. A NodeClass's overlays are evaluated while that's its published generation, so a
// republish reads as unevaluated until the controller evaluates it. It returns the first conflict or NotFound of a
// NodeClass whose entry changed since the controller read it, for the controller to requeue; the adjustments are
// published either way.
func (a *Adjustments) Publish(capacity map[InstanceTypeKey]CapacityOverlays, price map[OfferingKey]PriceOverlays, evaluated map[v1.NodeClassReference]int64) error {
	for k, v := range capacity {
		if cur, _ := a.capacity.Get(k, client.UnsafeDisableDeepCopy); !cur.Object.Equal(v) {
			a.capacity.Feed(k, v)
		}
	}
	for k, v := range price {
		if cur, _ := a.price.Get(k, client.UnsafeDisableDeepCopy); !cur.Object.Equal(v) {
			a.price.Feed(k, v)
		}
	}
	for k := range a.capacity.List(client.UnsafeDisableDeepCopy) {
		if _, ok := capacity[k]; !ok {
			a.capacity.Feed(k, nil)
		}
	}
	for k := range a.price.List(client.UnsafeDisableDeepCopy) {
		if _, ok := price[k]; !ok {
			a.price.Feed(k, nil)
		}
	}
	var errs error
	for _, k := range a.nodeClasses.kinds {
		// A read without a copy rules out the NodeClasses whose evaluated generation holds already; each other is read
		// again with a copy, by its name, and Updated from that read.
		for name, shared := range k.store.List(client.UnsafeDisableDeepCopy) {
			done := evaluated[k.ref(name)]
			if shared.Intent.OverlaysEvaluated.Value == done {
				continue
			}
			e, _ := k.store.Get(name)
			e.Intent.OverlaysEvaluated = state.Intended[int64]{Value: done}
			if err := k.evaluated.Update(name, &e); err != nil && errs == nil {
				errs = err
			}
		}
	}
	return errs
}
