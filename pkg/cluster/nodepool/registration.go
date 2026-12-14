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

package nodepool

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

const (
	// RegistrationBufferSize is how many of a NodePool's newest launch outcomes decide its registration health.
	RegistrationBufferSize = 4
	// RegistrationThresholdFalse is the share of failed outcomes at which NodeRegistrationHealthy is False.
	RegistrationThresholdFalse = 0.5
)

// RegistrationStatus is a NodePool's registration health, from its recent launch outcomes.
type RegistrationStatus int

const (
	RegistrationUnknown RegistrationStatus = iota
	RegistrationHealthy
	RegistrationUnhealthy
)

// RegistrationKey is the NodePool and the spec launch outcomes are of. Outcomes count only for the spec they're of, so
// a new NodePool or NodeClass spec starts with none.
type RegistrationKey struct {
	UID                 types.UID
	NodePoolGeneration  int64
	NodeClassGeneration int64
}

// RegistrationKeyOf returns the key of the NodePool's current spec, with its NodeClass at nodeClassGeneration.
func RegistrationKeyOf(nodePool *v1.NodePool, nodeClassGeneration int64) RegistrationKey {
	return RegistrationKey{UID: nodePool.UID, NodePoolGeneration: nodePool.Generation, NodeClassGeneration: nodeClassGeneration}
}

// RegistrationOutcome is one launch outcome: whether the NodeClaim registered, and why it didn't.
type RegistrationOutcome struct {
	Registered bool
	// Reason and Message say why a NodeClaim that didn't register failed.
	Reason, Message string
}

// Registration is the launch outcomes Karpenter records about a NodePool, a note field of its entry
// (Fields.Registration). The NodeClaim lifecycle controller is its one writer; the registration health
// controller derives the NodePool's NodeRegistrationHealthy condition from it. Each Jot folds one outcome in
// (RegistrationRecord). It goes with the NodePool, or once a NodePool of another UID takes its name.
//
// +state:equal
type Registration struct {
	// RegistrationKey is the NodePool and spec the outcomes are of. Outcomes recorded for an earlier NodePool of the same
	// name, or an earlier spec, don't count.
	RegistrationKey
	// Outcomes are the newest RegistrationBufferSize launch outcomes, oldest first: true for a NodeClaim that
	// registered, false for one that failed to launch or register. A stored slice is never modified.
	Outcomes []bool
	// Reason and Message are the newest failed outcome's.
	Reason, Message string
}

// RegistrationHealth is a NodePool's registration health from its recorded outcomes, with the newest failure's reason
// and message once it's unhealthy.
type RegistrationHealth struct {
	Status          RegistrationStatus
	Reason, Message string
}

// outcomes returns the outcomes recorded for the key, ignoring those of another NodePool or spec.
func (r Registration) outcomes(key RegistrationKey) []bool {
	if r.RegistrationKey != key {
		return nil
	}
	return r.Outcomes
}

// Health returns the registration health of the recorded outcomes, whichever spec they're of.
func (r Registration) Health() RegistrationHealth {
	status := registrationStatus(r.Outcomes)
	if status != RegistrationUnhealthy {
		return RegistrationHealth{Status: status}
	}
	return RegistrationHealth{Status: status, Reason: r.Reason, Message: r.Message}
}

// RegistrationHealthOf returns the NodePool's registration health from the outcomes recorded for its current spec, with
// its NodeClass at nodeClassGeneration. With none recorded, such as after a restart or a spec change, it's
// RegistrationUnknown.
func RegistrationHealthOf(nodePools Reader, nodePool *v1.NodePool, nodeClassGeneration int64) RegistrationHealth {
	r := RegistrationOf(nodePools, nodePool.Name)
	if r.outcomes(RegistrationKeyOf(nodePool, nodeClassGeneration)) == nil {
		return RegistrationHealth{}
	}
	return r.Health()
}

// RegistrationOf returns the launch outcomes recorded about the NodePool named name, of whichever NodePool and spec
// they're of: RegistrationHealth reads only those of a NodePool's current spec. Its Outcomes are the store's own, never
// modified.
func RegistrationOf(nodePools Reader, name string) Registration {
	e, _ := nodePools.Get(name)
	return e.Notes.Registration
}

// registrationInputs are what the registration health controller reads of a NodePool's entry: the NodePool's
// generation, and the spec and health of its recorded outcomes.
//
// +state:equal
type registrationInputs struct {
	generation int64
	key        RegistrationKey
	health     RegistrationHealth
}

// RegistrationSource enqueues each NodePool, by name, at startup, on a NodePool spec change, and when a recorded
// outcome changes its health, and not on the NodePool's every status update: the NodePool store narrowed to its
// generation and the spec and health of its outcomes. A NodePool that's gone takes its outcomes with it.
func RegistrationSource(nodePools Reader) source.SyncingSource {
	return nodePools.Source(state.SubsetOf(nodePools, func(_ string, e Entry) registrationInputs {
		var generation int64
		if e.Object != nil {
			generation = e.Object.Generation
		}
		r := e.Notes.Registration
		return registrationInputs{generation: generation, key: r.RegistrationKey, health: r.Health()}
	}))
}

// RegistrationRecord is one launch outcome of the NodePool and spec its key names: what a Jot of the NodePool's
// Registration folds in, under the store's lock, so that concurrent records for one NodePool lose none.
//
// +state:equal
type RegistrationRecord struct {
	RegistrationKey
	RegistrationOutcome
}

// Update returns field with r's outcome appended, keeping the newest RegistrationBufferSize, and the outcomes of any
// other key than r's dropped; its Reason and Message are the newest failed outcome's of r's key. The zero
// RegistrationRecord clears the outcomes.
func (r RegistrationRecord) Update(field Registration, _ RegistrationRecord) Registration {
	if r.Equal(RegistrationRecord{}) {
		return Registration{}
	}
	next := Registration{RegistrationKey: r.RegistrationKey, Outcomes: record(field.outcomes(r.RegistrationKey), r.Registered)}
	if field.RegistrationKey == r.RegistrationKey {
		next.Reason, next.Message = field.Reason, field.Message
	}
	if !r.Registered {
		next.Reason, next.Message = r.Reason, r.Message
	}
	return next
}

// Registrations is the handle of the launch outcomes recorded about NodePools, which the NodeClaim lifecycle
// controller, their one writer, notes.
type Registrations struct {
	// notes writes the note field Fields.Registration.
	notes *state.Notetaker[string, *v1.NodePool, Derived, Notes, Registration, RegistrationRecord]
}

// NewRegistrations returns the handle of the NodePools' launch outcomes, noted through notes, Writers.Registration.
func NewRegistrations(notes *state.Notetaker[string, *v1.NodePool, Derived, Notes, Registration, RegistrationRecord]) *Registrations {
	return &Registrations{notes: notes}
}

// nodePoolResource names the NodePools in the NotFound error of a Record for a NodePool cluster state doesn't hold.
var nodePoolResource = schema.GroupResource{Group: apis.Group, Resource: "nodepools"}

// Record records a launch outcome of the NodePool's current spec, with its NodeClass at nodeClassGeneration. It drops
// the oldest outcome once there are RegistrationBufferSize, and the outcomes of any other spec. The outcome is folded
// into the NodePool's outcomes under the store's lock (RegistrationRecord), so concurrent records for one NodePool
// lose none: its caller can't requeue an outcome, which it records once. It returns a NotFound error for a NodePool
// cluster state doesn't hold, which records nothing.
func (h *Registrations) Record(nodePool *v1.NodePool, nodeClassGeneration int64, outcome RegistrationOutcome) error {
	if _, ok := h.notes.Jot(nodePool.Name, RegistrationRecord{RegistrationKey: RegistrationKeyOf(nodePool, nodeClassGeneration), RegistrationOutcome: outcome}); !ok {
		return apierrors.NewNotFound(nodePoolResource, nodePool.Name)
	}
	return nil
}

// record returns outcomes with the outcome appended, keeping the newest RegistrationBufferSize, in a new slice.
func record(outcomes []bool, success bool) []bool {
	next := make([]bool, 0, RegistrationBufferSize)
	if len(outcomes) >= RegistrationBufferSize {
		outcomes = outcomes[len(outcomes)-RegistrationBufferSize+1:]
	}
	return append(append(next, outcomes...), success)
}

// registrationStatus is unhealthy once the failures reach RegistrationThresholdFalse of RegistrationBufferSize, healthy
// below that once a NodeClaim registered, and unknown otherwise: a success is what turns a NodePool healthy, and enough
// failures what turns it unhealthy.
func registrationStatus(outcomes []bool) RegistrationStatus {
	var registered, failed int
	for _, success := range outcomes {
		if success {
			registered++
		} else {
			failed++
		}
	}
	switch {
	case float64(failed)/float64(RegistrationBufferSize) >= RegistrationThresholdFalse:
		return RegistrationUnhealthy
	case registered > 0:
		return RegistrationHealthy
	default:
		return RegistrationUnknown
	}
}
