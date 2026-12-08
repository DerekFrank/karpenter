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
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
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

// Registration is the launch outcomes Karpenter records about a NodePool, in a plain store keyed by the NodePool's
// name, since outcomes accumulate. The NodeClaim lifecycle controller is its one writer; the registration health
// controller derives the NodePool's NodeRegistrationHealthy condition from it. It goes once the NodePool does.
type Registration struct {
	// RegistrationKey is the NodePool and spec the outcomes are of. Outcomes recorded for an earlier NodePool of the same
	// name, or an earlier spec, don't count.
	RegistrationKey
	// Outcomes are the newest RegistrationBufferSize launch outcomes, oldest first: true for a NodeClaim that
	// registered, false for one that failed to launch or register. A stored slice is never modified.
	Outcomes []bool // bounded: RegistrationBufferSize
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

// RegistrationHealth returns the NodePool's registration health from the outcomes recorded for its current spec, with
// its NodeClass at nodeClassGeneration. With none recorded, such as after a restart or a spec change, it's
// RegistrationUnknown.
func (n *NodePools) RegistrationHealth(nodePool *v1.NodePool, nodeClassGeneration int64) RegistrationHealth {
	r := n.registrations.get(nodePool.Name)
	if r.outcomes(RegistrationKeyOf(nodePool, nodeClassGeneration)) == nil {
		return RegistrationHealth{}
	}
	return r.Health()
}

// registrationStore is the Registration of each NodePool, by name. Its writes are read-modify-writes, serialized by mu:
// Record's, and the drop of a NodePool's outcomes once the NodePool is gone or another NodePool takes its name.
type registrationStore struct {
	mu    sync.Mutex
	store *state.Store[string, Registration, struct{}, struct{}]
}

// newRegistrationStore returns the registration store, which drops each NodePool's outcomes once nodePools no longer
// holds that NodePool, by UID.
func newRegistrationStore(nodePools *nodePoolStore) *registrationStore {
	r := &registrationStore{store: state.NewStore[string, Registration, struct{}, struct{}]()}
	nodePools.Subscribe(func(c state.Change[string, *v1.NodePool, NodePoolFields, NodePoolIntent]) {
		if c.Exists {
			return
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		cur, ok := r.store.Get(c.Key, client.UnsafeDisableDeepCopy)
		if !ok {
			return
		}
		if np, held := nodePools.Get(c.Key, client.UnsafeDisableDeepCopy); !held || np.Object.UID != cur.Object.UID {
			r.store.Feed(c.Key, Registration{})
		}
	})
	return r
}

// get returns the outcomes recorded about the NodePool named name.
func (r *registrationStore) get(name string) Registration {
	e, _ := r.store.Get(name, client.UnsafeDisableDeepCopy)
	return e.Object
}

// Registration returns the launch outcomes recorded about the NodePool named name, of whichever NodePool and spec
// they're of: RegistrationHealth reads only those of a NodePool's current spec. Its Outcomes are the store's own, never
// modified.
func (n *NodePools) Registration(name string) Registration { return n.registrations.get(name) }

// RegistrationSource enqueues each NodePool, by name, at startup, on a NodePool spec change, and when a recorded
// outcome changes its health, and not on the NodePool's every status update: the NodePool store narrowed to its
// generation, and the registration store narrowed to the spec and health of the outcomes. A NodePool that's gone
// takes its outcomes with it.
func (n *NodePools) RegistrationSource() source.SyncingSource {
	type inputs struct {
		Key    RegistrationKey
		Health RegistrationHealth
	}
	return multiSource{
		n.Source(state.SemanticTileOf(n.Reader, func(_ string, e NodePoolEntry) any { return e.Object.Generation })),
		n.registrations.store.Source(state.SemanticTileOf(n.registrations.store.Reader, func(_ string, e state.Entry[Registration, struct{}, struct{}]) any {
			return inputs{Key: e.Object.RegistrationKey, Health: e.Object.Health()}
		})),
	}
}

// Registrations is the handle of the launch outcomes recorded about NodePools, which the NodeClaim lifecycle
// controller, their one writer, holds.
type Registrations struct {
	nodePools *NodePools
}

func newRegistrations(n *NodePools) *Registrations {
	return &Registrations{nodePools: n}
}

// nodePoolResource names the NodePools in the NotFound error of a Record for a NodePool cluster state doesn't hold.
var nodePoolResource = schema.GroupResource{Group: apis.Group, Resource: "nodepools"}

// Record records a launch outcome of the NodePool's current spec, with its NodeClass at nodeClassGeneration. It drops
// the oldest outcome once there are RegistrationBufferSize, and the outcomes of any other spec. It reads the outcomes
// and feeds them under the registration store's mutex, so concurrent records for one NodePool lose none: its caller
// can't requeue an outcome, which it records once. It returns a NotFound error for a NodePool cluster state doesn't
// hold, which records nothing.
func (h *Registrations) Record(nodePool *v1.NodePool, nodeClassGeneration int64, outcome RegistrationOutcome) error {
	key := RegistrationKeyOf(nodePool, nodeClassGeneration)
	r := h.nodePools.registrations
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := h.nodePools.store.Get(nodePool.Name, client.UnsafeDisableDeepCopy); !ok {
		return apierrors.NewNotFound(nodePoolResource, nodePool.Name)
	}
	cur := r.get(nodePool.Name)
	next := Registration{RegistrationKey: key, Outcomes: record(cur.outcomes(key), outcome.Registered)}
	if cur.RegistrationKey == key {
		next.Reason, next.Message = cur.Reason, cur.Message
	}
	if !outcome.Registered {
		next.Reason, next.Message = outcome.Reason, outcome.Message
	}
	r.store.Feed(nodePool.Name, next)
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
