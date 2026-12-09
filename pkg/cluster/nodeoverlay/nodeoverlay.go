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

// Package nodeoverlay holds the NodeOverlays and their adjustments of the instance types and offerings, which the
// NodeOverlay evaluation publishes.
package nodeoverlay

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// Entry is a NodeOverlay's entry.
type Entry = state.Entry[*v1alpha1.NodeOverlay, struct{}]

// Store is the NodeOverlays, an object store by name, which follows them with the NodeOverlay feature gate.
type Store struct {
	state.Reader[string, *v1alpha1.NodeOverlay, struct{}]
	store *state.Store[string, *v1alpha1.NodeOverlay, struct{}]
}

// New returns the NodeOverlay store, following from.
func New(from *overlay.Source) *Store {
	store := state.NewObjectStore[string, *v1alpha1.NodeOverlay, struct{}](from)
	return &Store{Reader: store.Reader, store: store}
}

// Start runs the store, which State.Register adds to the manager with the NodeOverlay feature gate.
func (s *Store) Start(ctx context.Context) error { return s.store.Start(ctx) }

// Close closes the store.
func (s *Store) Close() { s.store.Close() }

// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, and, through
// nodeclass.Evaluations, of each NodeClass's overlay evaluation, for the nodeoverlay controller, their one writer. The
// adjustments are synthetic stores keyed as the instance types and offerings are, by NodeClass and name, which
// instancetype.Store.DeriveOverlays carries onto those entries' CapacityOverlays and PriceOverlays.
type Adjustments struct {
	capacity    *state.Store[instancetype.Key, instancetype.CapacityOverlays, struct{}]
	price       *state.Store[instancetype.OfferingKey, instancetype.PriceOverlays, struct{}]
	evaluations *nodeclass.Evaluations
}

// NewAdjustments returns the handle of the NodeOverlays' adjustments, which it derives onto instanceTypes' entries.
func NewAdjustments(instanceTypes *instancetype.Store, evaluations *nodeclass.Evaluations) *Adjustments {
	a := &Adjustments{
		capacity:    state.NewStore[instancetype.Key, instancetype.CapacityOverlays, struct{}](),
		price:       state.NewStore[instancetype.OfferingKey, instancetype.PriceOverlays, struct{}](),
		evaluations: evaluations,
	}
	instanceTypes.DeriveOverlays(a.capacity.Reader, a.price.Reader)
	return a
}

// Close closes the adjustments' stores.
func (a *Adjustments) Close() {
	a.capacity.Close()
	a.price.Close()
}

// Publish makes capacity and price the adjustments of every instance type and offering, entry by entry: it feeds each
// adjustment that changed, then drops each it no longer has. It then records, on each NodeClass's entry,
// the published generation evaluated holds for it, the one whose instance types the controller matched the overlays
// against, or zero for one it didn't evaluate (nodeclass.Evaluations.Record).
func (a *Adjustments) Publish(capacity map[instancetype.Key]instancetype.CapacityOverlays, price map[instancetype.OfferingKey]instancetype.PriceOverlays, evaluated map[v1.NodeClassReference]int64) {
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
	a.evaluations.Record(evaluated)
}
