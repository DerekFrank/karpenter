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
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
)

// Derived is what's derived of a NodeOverlay: nothing, since its one field is a note, in Notes.
//
// +state:derived:store=NodeOverlay,key=string,object=*v1alpha1.NodeOverlay,notes=Notes
type Derived struct{}

// Notes are the records about a NodeOverlay that no rebuild from the objects reproduces: the evaluation's validation.
type Notes struct {
	// Validation is the evaluation's validation of the NodeOverlay, a note field of its entry the evaluation, its
	// one writer, notes until the NodeOverlay goes or another UID replaces it.
	//
	// +state:notes
	Validation Validation
}

// Validation is the evaluation's validation of a NodeOverlay at a generation: valid, with no Reason, or invalid, with
// the Reason and Message the NodeOverlay's ValidationSucceeded condition reports.
//
// +state:contribution=value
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

// Valid returns whether the validation found the NodeOverlay valid.
func (v Validation) Valid() bool { return v.Reason == "" }

// ValidationOf returns the NodeOverlay's validation, the zero Validation until the evaluation validated it.
func ValidationOf(e Entry) Validation { return e.Notes.Validation }

// Writers are the writers of the NodeOverlays' note field, its one writer, which New attaches to the store it builds
// and cluster.State hands to the NodeOverlay evaluation.
type Writers struct {
	// Validation writes the NodeOverlays' validations (Validations).
	Validation *state.Notetaker[string, string, *v1alpha1.NodeOverlay, Derived, Notes, Validation]
}

// New returns the NodeOverlay store, following from, and the Writers of its note field.
//
// The store is the NodeOverlays, an object store by name, which follows them with the NodeOverlay feature gate.
//
//statelint:builder
func New(g *state.Gate, from *overlay.Source) (*Store, Writers) {
	w := Writers{Validation: state.NotetakerOf(Fields.Validation)}
	return state.NewObjectStore[string, *v1alpha1.NodeOverlay, Derived, Notes](from, g, state.WithNotetaker(w.Validation)), w
}

// Validations is the handle of the NodeOverlays' validations, note fields of their entries, for the NodeOverlay
// evaluation, their one writer.
type Validations struct {
	overlays Reader
	notes    *state.Notetaker[string, string, *v1alpha1.NodeOverlay, Derived, Notes, Validation]
}

// NewValidations returns the handle of the NodeOverlays' validations, read from overlays and noted through notes,
// Writers.Validation.
func NewValidations(overlays Reader, notes *state.Notetaker[string, string, *v1alpha1.NodeOverlay, Derived, Notes, Validation]) *Validations {
	return &Validations{overlays: overlays, notes: notes}
}

// Validate notes v on the NodeOverlay named name, if it's still the one of uid at v's generation and its validation
// differs. It returns whether the NodeOverlay has v.
func (s *Validations) Validate(name string, uid types.UID, v Validation) bool {
	if e, ok := s.overlays.Get(name); ok && e.Object.UID == uid && ValidationOf(e) == v {
		return true
	}
	_, ok := s.notes.Jot(name, []string{name}, v, 0, func(_ string, e Entry) bool {
		return e.Object != nil && e.Object.UID == uid && e.Object.Generation == v.Generation
	})
	return ok
}

// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, for the NodeOverlay
// evaluation, their one writer. The adjustments are synthetic stores keyed as the instance types and offerings are, by NodeClass and name, which
// the instance type store's Derivers carry onto those entries' CapacityOverlays and PriceOverlays.
//
//storelint:hydrator
type Adjustments struct {
	capacity *instancetype.CapacityAdjustmentStore
	price    *instancetype.PriceAdjustmentStore
}

// NewAdjustments returns the handle of the NodeOverlays' adjustments, which the instance type store is built from
// (Capacity and Price). Its stores join g, which closes them.
//
//statelint:builder
func NewAdjustments(g *state.Gate) *Adjustments {
	return &Adjustments{
		capacity: state.NewStore[instancetype.Key, instancetype.CapacityOverlays, instancetype.CapacityAdjustmentDerived, struct{}](state.WithGate(g)),
		price:    state.NewStore[instancetype.OfferingKey, instancetype.PriceOverlays, instancetype.PriceAdjustmentDerived, struct{}](state.WithGate(g)),
	}
}

// Capacity is the capacity adjustments' Reader, which the instance type store derives each entry's CapacityOverlays
// from.
func (a *Adjustments) Capacity() instancetype.CapacityAdjustmentReader {
	return a.capacity.Reader
}

// Price is the price adjustments' Reader, which the offering store derives each entry's PriceOverlays from.
func (a *Adjustments) Price() instancetype.PriceAdjustmentReader {
	return a.price.Reader
}

// Publish makes capacity and price the adjustments of every instance type and offering, entry by entry: it feeds each
// adjustment that changed, then drops each it no longer has.
func (a *Adjustments) Publish(capacity map[instancetype.Key]instancetype.CapacityOverlays, price map[instancetype.OfferingKey]instancetype.PriceOverlays) {
	for k, v := range capacity {
		if cur, _ := a.capacity.Get(k); !cur.Object.Equal(v) {
			a.capacity.Feed(k, v)
		}
	}
	for k, v := range price {
		if cur, _ := a.price.Get(k); !cur.Object.Equal(v) {
			a.price.Feed(k, v)
		}
	}
	for k := range a.capacity.List() {
		if _, ok := capacity[k]; !ok {
			a.capacity.Feed(k, nil)
		}
	}
	for k := range a.price.List() {
		if _, ok := price[k]; !ok {
			a.price.Feed(k, nil)
		}
	}
}
