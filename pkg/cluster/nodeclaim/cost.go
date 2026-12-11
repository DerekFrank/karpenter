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
	"fmt"
	"math"
	"sync"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// costLabels are the labels a NodeClaim is priced by. A NodeClaim without every one of them costs nothing until it has
// them.
var costLabels = []string{corev1.LabelInstanceTypeStable, v1.CapacityTypeLabelKey, corev1.LabelTopologyZone, v1.NodePoolLabelKey}

// Cost is a price per hour in millionths, rounded, which a NodePool's NodeClaims' prices sum in, so that the sum
// returns exactly to what it was once the NodeClaims it added are gone, which a sum of float64s doesn't.
type Cost int64

// CostOf returns price, per hour, in millionths, rounded.
func CostOf(price float64) Cost { return Cost(math.Round(price * 1e6)) }

// PerHour returns the cost per hour.
func (c Cost) PerHour() float64 { return float64(c) / 1e6 }

// pricedOffering is what a NodeClaim is priced by: its NodeClass's instance type's offering in its zone and capacity
// type and, for a NodeClaim of a reservation, of its reservation.
type pricedOffering struct {
	instanceType       instancetype.Key
	zone, capacityType string
	// reservationID is the reservation of a reserved NodeClaim, by its cloudprovider.ReservationIDLabel, and empty for
	// any other, or one without the label.
	reservationID string
}

// nodeClaimCost prices each NodeClaim onto its own entry's Derived.Cost.
type nodeClaimCost struct {
	// ctx is the context the NodeClaimPriceProvider prices NodeClaims with.
	ctx context.Context
	log logr.Logger
	// unpriced are the offerings a NodeClaim was priced at nothing for, each logged once. Nothing drops one, so it
	// holds every offering ever priced at nothing over the process's life: one a provider reports no offering for.
	unpriced sync.Map
}

// priceInputs is what a NodeClaim's price reads of its entry: the NodeClaim, whether its NodeClass is evaluated, and
// the instance type and price overlays it's priced by, each compared by identity, so that a write of the entry's other
// fields, such as a pod binding to its node, reprices nothing.
//
// +state:equal
type priceInputs struct {
	nodeClaim          *v1.NodeClaim
	nodeClassEvaluated bool
	pricedInstanceType SharedInstanceType
	priceOverlays      state.Map[instancetype.OfferingKey, instancetype.PriceOverlays] // bounded: an instance type's reservations in a zone
}

func priceInputsOf(_ string, e Entry) priceInputs {
	return priceInputs{nodeClaim: e.Object, nodeClassEvaluated: e.Derived.NodeClassEvaluated,
		pricedInstanceType: e.Derived.PricedInstanceType, priceOverlays: e.Derived.PriceOverlays}
}

// costOf prices each NodeClaim with every costLabel onto its entry's Derived.Cost: the price the
// NodeClaimPriceProvider gives for the NodeClaim alone, or else, once its NodeClass's instance types are published,
// with its NodeOverlays evaluated, for its current generation, and 0 until then, its offering's price with the
// NodeOverlays its own labels meet applied. A NodeClaim carries its NodePool's name and template labels as labels from
// its creation, so an overlay whose condition is on the NodePool is decided by the NodeClaim alone, and the cost reads
// no NodePool. It reads the NodeClaim's own entry alone (priceInputs): its NodeClassEvaluated, PricedInstanceType and
// PriceOverlays, which instanceTypesOf carries from the NodeClass, instance type and offering stores, so that a
// publish, an evaluation or a price the provider publishes reprices it one hop later.
func costOf(ctx context.Context) *state.DerivedField[string, string, *v1.NodeClaim, Derived, state.Value[float64]] {
	c := &nodeClaimCost{ctx: ctx, log: log.FromContext(ctx)}
	return state.DeriveFromSelf(priceInputsOf,
		func(name string, in priceInputs) string {
			if _, ok := pricedOfferingOf(in.nodeClaim); !ok {
				return ""
			}
			return name
		},
		func(_ string, in priceInputs) state.Value[float64] {
			return state.Value[float64]{V: c.price(in)}
		},
		Fields.Cost,
	)
}

// pricedOfferingOf returns the offering a NodeClaim is priced by, and false for a NodeClaim without a NodeClass or
// every costLabel.
func pricedOfferingOf(nodeClaim *v1.NodeClaim) (pricedOffering, bool) {
	if nodeClaim.Spec.NodeClassRef == nil {
		return pricedOffering{}, false
	}
	for _, key := range costLabels {
		if _, ok := nodeClaim.Labels[key]; !ok {
			return pricedOffering{}, false
		}
	}
	o := pricedOffering{
		instanceType: instancetype.Key{NodeClass: *nodeClaim.Spec.NodeClassRef, Name: nodeClaim.Labels[corev1.LabelInstanceTypeStable]},
		zone:         nodeClaim.Labels[corev1.LabelTopologyZone],
		capacityType: nodeClaim.Labels[v1.CapacityTypeLabelKey],
	}
	if o.capacityType == v1.CapacityTypeReserved && cloudprovider.ReservationIDLabel != "" {
		o.reservationID = nodeClaim.Labels[cloudprovider.ReservationIDLabel]
	}
	return o, true
}

// slot returns what the offerings that may price o share with it: its instance type, zone and capacity type.
func (o pricedOffering) slot() offeringSlot {
	return offeringSlot{instanceType: o.instanceType, zone: o.zone, capacityType: o.capacityType}
}

// offering returns the first offering of the instance type it of o's zone and capacity type, and of o's reservation for
// a NodeClaim of one: two reservations of an instance type in a zone are two offerings, each priced apart.
func (o pricedOffering) offering(it *cloudprovider.InstanceType) (*cloudprovider.Offering, bool) {
	if it == nil {
		return nil, false
	}
	for _, offering := range it.Offerings {
		if offering.Zone() != o.zone || offering.CapacityType() != o.capacityType {
			continue
		}
		if o.reservationID != "" && offering.ReservationID() != o.reservationID {
			continue
		}
		return offering, true
	}
	return nil, false
}

// dependOnNodePool returns whether the adjustments a NodeClaim meets depend on its NodePool's name and template labels,
// which its own labels carry: the first whose condition every NodeClaim meets, the one with none, decides for every
// NodeClaim.
func dependOnNodePool(p instancetype.PriceOverlays) bool {
	return len(p) > 0 && len(p[0].Condition) > 0
}

// price returns what a NodeClaim with every costLabel costs per hour: the price the NodeClaimPriceProvider gives for
// the NodeClaim alone, or else its offering's, from its own entry, which is 0 until its NodeClass's instance types are
// published, with its NodeOverlays evaluated, for its current generation, 0 while they don't hold its instance type,
// and 0, logged once per offering, when its instance type has no offering that prices it.
func (c *nodeClaimCost) price(in priceInputs) float64 {
	nodeClaim := in.nodeClaim
	// A price the provider gives the NodeClaim alone comes from neither the published instance types nor the overlays,
	// so it doesn't wait on them.
	if price, ok := cloudprovider.PriceNodeClaim(c.ctx, nodeClaim, nil); ok {
		return price
	}
	if !in.nodeClassEvaluated {
		return 0
	}
	o, _ := pricedOfferingOf(nodeClaim)
	// An instance type the NodeClass's published instance types don't hold prices nothing, unlogged: its NodeClaims are
	// those of an instance type the provider no longer reports, or of a NodeClass going away, whose instance types the
	// feed drops while its NodeClassEvaluated is still on its way to them.
	it := in.pricedInstanceType.InstanceType
	if it == nil {
		return 0
	}
	offering, ok := o.offering(it)
	if !ok {
		c.logUnpriced(nodeClaim, o)
		return 0
	}
	price := offering.Price
	overlays, _ := in.priceOverlays.Get(instancetype.OfferingKeyOf(o.instanceType, offering))
	if len(overlays) == 0 {
		return price
	}
	if !dependOnNodePool(overlays) {
		return cloudprovider.AdjustedPrice(price, overlays[0].Price)
	}
	// The NodeClaim's labels hold its NodePool's name and template labels, which the overlays' conditions are on.
	if adjustment, ok := overlays.For(scheduling.NewLabelRequirements(nodeClaim.Labels)); ok {
		return cloudprovider.AdjustedPrice(price, adjustment)
	}
	return price
}

// logUnpriced logs, once per offering, a NodeClaim that nothing prices: its NodeClass's instance types are published,
// and its instance type has no offering of its zone and capacity type, and reservation for a NodeClaim of one.
func (c *nodeClaimCost) logUnpriced(nodeClaim *v1.NodeClaim, o pricedOffering) {
	if _, logged := c.unpriced.LoadOrStore(o, struct{}{}); logged {
		return
	}
	c.log.Error(fmt.Errorf("offering not found"), "offering price unknown, cost tracking counts its nodeclaims at nothing",
		"NodeClaim", klog.KObj(nodeClaim), "instance-type", o.instanceType.Name, "zone", o.zone, "capacity-type", o.capacityType)
}
