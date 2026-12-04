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
	"context"
	"fmt"
	"math"
	"sync"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/state"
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

// costSum is a contribution of a Cost to a field that sums every source's. The zero costSum contributes nothing.
type costSum Cost

// Update returns f with x in place of prev.
func (x costSum) Update(f Cost, prev costSum) Cost { return f + Cost(x) - Cost(prev) }

func (x costSum) Equal(o costSum) bool { return x == o }

// pricedOffering is what a NodeClaim is priced by: its NodeClass's instance type's offering in its zone and capacity
// type and, for a NodeClaim of a reservation, of its reservation.
type pricedOffering struct {
	instanceType       InstanceTypeKey
	zone, capacityType string
	// reservationID is the reservation of a reserved NodeClaim, by its cloudprovider.ReservationIDLabel, and empty for
	// any other, or one without the label.
	reservationID string
}

// nodeClaimCost prices each NodeClaim onto its own entry's Derived.Cost.
type nodeClaimCost struct {
	// ctx is the context the NodeClaimPriceProvider prices NodeClaims with.
	ctx           context.Context
	log           logr.Logger
	instanceTypes *InstanceTypes
	nodePools     state.Reader[string, *v1.NodePool, NodePoolFields, NodePoolIntent]
	// unpriced are the offerings a NodeClaim was priced at nothing for, each logged once. Nothing drops one, so it
	// holds every offering ever priced at nothing over the process's life: one a provider reports no offering for.
	unpriced sync.Map
}

// deriveCost prices each NodeClaim with every costLabel onto its entry's Derived.Cost: the price the
// NodeClaimPriceProvider gives for the NodeClaim alone, or else, once its NodeClass's instance types are published,
// with its NodeOverlays evaluated, for its current generation, and 0 until then, its offering's price with the
// NodeOverlays its NodePool meets applied. It Reads the NodeClaim's NodeClass, so that a publish or an evaluation prices it; its instance type,
// so that a price the provider publishes reprices it; its offering, while an overlay prices one of the instance type's
// offerings; and its NodePool, while an overlay whose condition the NodePool decides prices the offering.
func (n *NodeClaims) deriveCost(ctx context.Context, instanceTypes *InstanceTypes, nodePools *NodePools) {
	c := &nodeClaimCost{ctx: ctx, log: log.FromContext(ctx), instanceTypes: instanceTypes, nodePools: nodePools.Reader}
	opts := make([]state.DeriveOption, 0, len(instanceTypes.nodeClasses.kinds)+3)
	for _, k := range instanceTypes.nodeClasses.kinds {
		// The NodeClaim's own NodeClassRef is the NodeClass it was launched from, which keys its instance type's entry
		// (pricedOfferingOf), rather than its NodePool's nodeClassRef, which may since name another.
		opts = append(opts, state.Reads(k.store.Reader, func(_ string, e NodeClaimEntry) []string {
			if ref := e.Object.Spec.NodeClassRef; ref != nil && ref.GroupKind() == k.gk {
				return []string{ref.Name}
			}
			return nil
		}))
	}
	opts = append(opts,
		state.Reads(instanceTypes.Reader, func(_ string, e NodeClaimEntry) []InstanceTypeKey {
			if o, ok := pricedOfferingOf(e.Object); ok {
				return []InstanceTypeKey{o.instanceType}
			}
			return nil
		}),
		state.Reads(instanceTypes.Offerings, func(_ string, e NodeClaimEntry) []OfferingKey {
			if key, _, ok := c.overlaidOffering(e.Object); ok {
				return []OfferingKey{key}
			}
			return nil
		}),
		state.Reads(nodePools.Reader, func(_ string, e NodeClaimEntry) []string {
			if _, overlays, ok := c.overlaidOffering(e.Object); ok && overlays.dependOnNodePool() {
				return []string{e.Object.Labels[v1.NodePoolLabelKey]}
			}
			return nil
		}),
	)
	state.Derive(n.Reader, n.store,
		func(name string, e NodeClaimEntry) string {
			if _, ok := pricedOfferingOf(e.Object); !ok {
				return ""
			}
			return name
		},
		func(_ string, e NodeClaimEntry) state.Value[float64] {
			return state.Value[float64]{V: c.price(e.Object)}
		},
		func(d *NodeClaimDerived) *float64 { return &d.Cost },
		opts...,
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
		instanceType: InstanceTypeKey{NodeClass: *nodeClaim.Spec.NodeClassRef, Name: nodeClaim.Labels[corev1.LabelInstanceTypeStable]},
		zone:         nodeClaim.Labels[corev1.LabelTopologyZone],
		capacityType: nodeClaim.Labels[v1.CapacityTypeLabelKey],
	}
	if o.capacityType == v1.CapacityTypeReserved && cloudprovider.ReservationIDLabel != "" {
		o.reservationID = nodeClaim.Labels[cloudprovider.ReservationIDLabel]
	}
	return o, true
}

// offering returns the first offering of the instance type entry it of o's zone and capacity type, and of o's
// reservation for a NodeClaim of one: two reservations of an instance type in a zone are two offerings, each priced
// apart.
func (o pricedOffering) offering(it InstanceTypeEntry) (*cloudprovider.Offering, bool) {
	if it.Object.InstanceType == nil {
		return nil, false
	}
	for _, offering := range it.Object.Offerings {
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

// overlaidOffering returns the key and the price adjustments of the offering a NodeClaim is priced by, and false
// unless an overlay prices one of its instance type's offerings: the instance type's entry counts them, so the
// offering is read only then.
func (c *nodeClaimCost) overlaidOffering(nodeClaim *v1.NodeClaim) (OfferingKey, PriceOverlays, bool) {
	o, ok := pricedOfferingOf(nodeClaim)
	if !ok {
		return OfferingKey{}, nil, false
	}
	it, _ := c.instanceTypes.Get(o.instanceType, client.UnsafeDisableDeepCopy)
	if it.Derived.OverlaidOfferings == 0 {
		return OfferingKey{}, nil, false
	}
	offering, ok := o.offering(it)
	if !ok {
		return OfferingKey{}, nil, false
	}
	key := OfferingKeyOf(o.instanceType, offering)
	e, _ := c.instanceTypes.Offerings.Get(key, client.UnsafeDisableDeepCopy)
	return key, e.Derived.PriceOverlays, true
}

// dependOnNodePool returns whether the adjustments a NodePool meets depend on the NodePool: the first whose
// condition every NodePool meets, the one with none, decides for every NodePool.
func (p PriceOverlays) dependOnNodePool() bool {
	return len(p) > 0 && len(p[0].Condition) > 0
}

// price returns what a NodeClaim with every costLabel costs per hour: the price the NodeClaimPriceProvider gives for
// the NodeClaim alone, or else its offering's, which is 0 until its NodeClass's instance types are published, with its
// NodeOverlays evaluated, for its current generation, and 0, logged once per offering, when nothing prices it.
func (c *nodeClaimCost) price(nodeClaim *v1.NodeClaim) float64 {
	// A price the provider gives the NodeClaim alone comes from neither the published instance types nor the overlays,
	// so it doesn't wait on them.
	if price, ok := cloudprovider.PriceNodeClaim(c.ctx, nodeClaim, nil); ok {
		return price
	}
	if !c.instanceTypes.evaluated(c.instanceTypes.nodeClasses.Get(*nodeClaim.Spec.NodeClassRef, client.UnsafeDisableDeepCopy)) {
		return 0
	}
	o, _ := pricedOfferingOf(nodeClaim)
	it, _ := c.instanceTypes.Get(o.instanceType, client.UnsafeDisableDeepCopy)
	offering, ok := o.offering(it)
	if !ok {
		c.logUnpriced(nodeClaim, o)
		return 0
	}
	price := offering.Price
	if it.Derived.OverlaidOfferings == 0 {
		return price
	}
	e, _ := c.instanceTypes.Offerings.Get(OfferingKeyOf(o.instanceType, offering), client.UnsafeDisableDeepCopy)
	overlays := e.Derived.PriceOverlays
	if len(overlays) == 0 {
		return price
	}
	if !overlays.dependOnNodePool() {
		return cloudprovider.AdjustedPrice(price, overlays[0].Price)
	}
	// Until the NodePool is in its store, the overlays whose condition it decides don't apply.
	np, ok := c.nodePools.Get(nodeClaim.Labels[v1.NodePoolLabelKey], client.UnsafeDisableDeepCopy)
	if !ok {
		return price
	}
	if adjustment, ok := overlays.For(nodePoolRequirements(np.Object)); ok {
		return cloudprovider.AdjustedPrice(price, adjustment)
	}
	return price
}

// logUnpriced logs, once per offering, a NodeClaim that nothing prices: its NodeClass's instance types are published,
// and have no offering of its instance type, zone and capacity type, and reservation for a NodeClaim of one.
func (c *nodeClaimCost) logUnpriced(nodeClaim *v1.NodeClaim, o pricedOffering) {
	if _, logged := c.unpriced.LoadOrStore(o, struct{}{}); logged {
		return
	}
	c.log.Error(fmt.Errorf("offering not found"), "offering price unknown, cost tracking counts its nodeclaims at nothing",
		"NodeClaim", klog.KObj(nodeClaim), "instance-type", o.instanceType.Name, "zone", o.zone, "capacity-type", o.capacityType)
}
