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

// Package records holds the store of the prediction sources' records, by source: what prediction.Store reads, and
// what its Writer, a hydrator, feeds.
package records

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"time"

	"github.com/awslabs/operatorpkg/state"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/events"
)

// WorkloadReference identifies the workload a prediction applies to by name rather than UID, matching how a VPA targets
// workloads, so a workload that's deleted and recreated with the same name keeps its prediction.
type WorkloadReference struct {
	schema.GroupKind
	types.NamespacedName
}

// Prediction holds the predicted resource requests for all containers of a workload.
// Maps container name to its predicted resource requests.
type Prediction struct {
	Containers map[string]corev1.ResourceList
}

// Event is the event a source's writer last decided on for the source, at the source's version.
type Event struct {
	Version string
	Event   events.Event
}

// Record is a prediction source's record, a synthetic object its writer feeds: the prediction it stores for a
// workload, if any, with the source's creation time, by which a workload's contending sources tie-break, and the event
// the writer last decided on for it, if any. A source with neither has no record.
type Record struct {
	Workload   WorkloadReference
	Prediction *Prediction
	CreatedAt  time.Time
	Event      *Event
}

// Equal reports whether a and b are the same record, so that a feed of an unchanged one writes nothing: a source's
// writer recomputes its prediction on every update, so predictions compare by value, and an event compares by its
// version, which its publisher publishes it once per.
func (a Record) Equal(b Record) bool {
	return a.Workload == b.Workload && a.CreatedAt.Equal(b.CreatedAt) &&
		(a.Event == nil) == (b.Event == nil) && (a.Event == nil || a.Event.Version == b.Event.Version) &&
		equality.Semantic.DeepEqual(a.Prediction, b.Prediction)
}

// Derived are the fields derived about a source's record: none.
//
// +state:derived:store=Record,key=types.NamespacedName,object=Record
type Derived struct{}

// EventVersion is what an event's publisher wakes on of a record: the version of its event, empty without one.
//
// +state:equal
type EventVersion struct {
	Version string
}

// EventVersionOf returns the version of e's event, empty without one.
func EventVersionOf(_ types.NamespacedName, e Entry) EventVersion {
	if e.Object.Event == nil {
		return EventVersion{}
	}
	return EventVersion{Version: e.Object.Event.Version}
}

// ByWorkload indexes the records that store a prediction by the workload it applies to: the workload's contending
// sources.
var ByWorkload = state.IndexOn(func(_ types.NamespacedName, e Entry) []WorkloadReference {
	if e.Object.Prediction == nil {
		return nil
	}
	return []WorkloadReference{e.Object.Workload}
})

// New returns the store of the prediction sources' records, by source, indexed ByWorkload.
//
//storelint:builder
func New() *Store {
	return state.NewStore[types.NamespacedName, Record, Derived](state.WithEqual(Record.Equal), state.WithIndex(ByWorkload))
}
