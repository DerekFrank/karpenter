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
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/scheduling"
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
