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

// Package nodeoverlay holds the NodeOverlays, their evaluation against every NodeClass's instance types and offerings,
// and what it publishes: each NodeOverlay's validation, on its entry, and the adjustments of the instance types and
// offerings. It writes nothing to the API server: the nodeoverlay status controller reports each validation in its
// NodeOverlay's status.
package nodeoverlay

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived is what's derived of a NodeOverlay.
//
// +state:derived:store=NodeOverlay,key=string,object=*v1alpha1.NodeOverlay
type Derived struct {
	// Validation is the evaluation's validation of the NodeOverlay, a held-only field of its entry the evaluation, its
	// one writer, holds until the NodeOverlay goes or another UID replaces it.
	//
	// +state:holds
	Validation Validation
}

// Validation is the evaluation's validation of a NodeOverlay at a generation: valid, with no Reason, or invalid, with
// the Reason and Message the NodeOverlay's ValidationSucceeded condition reports.
type Validation struct {
	// Generation is the generation of the NodeOverlay the evaluation validated, zero before it validated any.
	Generation int64
	// Reason is why the NodeOverlay is invalid, empty for a valid one.
	Reason string
	// Message describes Reason.
	Message string
}

const (
	// ReasonRuntimeValidation is the Reason of a NodeOverlay that fails its runtime validation.
	ReasonRuntimeValidation = "RuntimeValidation"
	// ReasonConflict is the Reason of a NodeOverlay that conflicts with another NodeOverlay.
	ReasonConflict = "Conflict"
)

// Equal compares the validations.
func (v Validation) Equal(o Validation) bool { return v == o }

// Update returns v, which sets the held-only field, as a state.Value does.
func (v Validation) Update(Validation, Validation) Validation { return v }

// Covers returns whether v validated anything.
func (v Validation) Covers(Validation) bool { return v != Validation{} }

// Valid returns whether the validation found the NodeOverlay valid.
func (v Validation) Valid() bool { return v.Reason == "" }

// ValidationOf returns the NodeOverlay's validation, the zero Validation until the evaluation validated it.
func ValidationOf(e Entry) Validation { return e.Derived.Validation }

// Store is the NodeOverlays, an object store by name, which follows them with the NodeOverlay feature gate.
type Store struct {
	Reader
	store       *objectStore
	validations *state.Holds[string, string, *v1alpha1.NodeOverlay, Derived, Validation]
}

// New returns the NodeOverlay store, following from.
func New(from *overlay.Source) *Store {
	store := state.NewObjectStore[string, *v1alpha1.NodeOverlay, Derived](from)
	return &Store{Reader: store.Reader, store: store, validations: Fields.Validation.Holds(store)}
}

// validate holds v on the NodeOverlay named name, if it's still the one of uid at v's generation and its validation
// differs. It returns whether the NodeOverlay holds v.
func (s *Store) validate(name string, uid types.UID, v Validation) bool {
	if e, ok := s.Get(name, client.UnsafeDisableDeepCopy); ok && e.Object.UID == uid && ValidationOf(e) == v {
		return true
	}
	_, ok := s.validations.Set(name, []string{name}, v, 0, func(_ string, e Entry) bool {
		return e.Object != nil && e.Object.UID == uid && e.Object.Generation == v.Generation
	})
	return ok
}

// Start runs the store, which State.Register adds to the manager with the NodeOverlay feature gate.
func (s *Store) Start(ctx context.Context) error { return s.store.Start(ctx) }

// Close closes the store.
func (s *Store) Close() { s.store.Close() }

// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, and, through
// nodeclass.Evaluations, of each NodeClass's overlay evaluation, for the NodeOverlay evaluation, their one writer. The
// adjustments are synthetic stores keyed as the instance types and offerings are, by NodeClass and name, which
// the instance type store's DerivedFields carry onto those entries' CapacityOverlays and PriceOverlays.
type Adjustments struct {
	capacity    *state.Store[instancetype.Key, instancetype.CapacityOverlays, struct{}]
	price       *state.Store[instancetype.OfferingKey, instancetype.PriceOverlays, struct{}]
	evaluations *nodeclass.Evaluations
}

// NewAdjustments returns the handle of the NodeOverlays' adjustments, which the instance type store is built from
// (Capacity and Price), and of each NodeClass's overlay evaluation, through evaluations.
func NewAdjustments(evaluations *nodeclass.Evaluations) *Adjustments {
	return &Adjustments{
		capacity:    state.NewStore[instancetype.Key, instancetype.CapacityOverlays, struct{}](),
		price:       state.NewStore[instancetype.OfferingKey, instancetype.PriceOverlays, struct{}](),
		evaluations: evaluations,
	}
}

// Capacity is the capacity adjustments' Reader, which the instance type store derives each entry's CapacityOverlays
// from.
func (a *Adjustments) Capacity() state.Reader[instancetype.Key, instancetype.CapacityOverlays, struct{}] {
	return a.capacity.Reader
}

// Price is the price adjustments' Reader, which the offering store derives each entry's PriceOverlays from.
func (a *Adjustments) Price() state.Reader[instancetype.OfferingKey, instancetype.PriceOverlays, struct{}] {
	return a.price.Reader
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
