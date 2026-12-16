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

package cloudprovider

import (
	"context"

	"github.com/awslabs/operatorpkg/state"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// OfferingKey names one entry of an OfferingSource's instance types: one instance type of one NodeClass.
type OfferingKey struct {
	NodeClass    v1.NodeClassReference
	InstanceType string
}

// NodeClassStatus is where an OfferingSource stands on one NodeClass: the version of the NodeClass, by UID and
// generation, that it was last handed and resolved, the generation its instance types reflect, and whether the
// resolution succeeded. A source that reports no status for a NodeClass hasn't resolved any version of it.
type NodeClassStatus struct {
	// UID is the UID of the NodeClass the source resolved.
	UID types.UID
	// Generation is the generation of the NodeClass the source was handed and resolved.
	Generation int64
	// ObservedGeneration is the generation of the NodeClass that the source's instance types for it reflect, such as
	// the generation a provider's own NodeClass status was computed for. It lags Generation while the provider's state
	// hasn't caught up with the spec it was handed, which is no failure: the source resolves again once it has, such as
	// on the NodeClass's status update, which hands it the NodeClass again.
	ObservedGeneration int64
	// Err is why the source failed to resolve the NodeClass at Generation, or nil once it resolved it. A failed
	// resolution keeps the instance types the source held, and their ObservedGeneration.
	Err error
}

// Failed returns whether the source failed to resolve the NodeClass at the status's generation.
func (s NodeClassStatus) Failed() bool { return s.Err != nil }

// Equal compares two statuses by their versions and their errors' messages.
func (s NodeClassStatus) Equal(o NodeClassStatus) bool {
	if s.UID != o.UID || s.Generation != o.Generation || s.ObservedGeneration != o.ObservedGeneration || (s.Err == nil) != (o.Err == nil) {
		return false
	}
	return s.Err == nil || s.Err.Error() == o.Err.Error()
}

// OfferingSource is a cloud provider's instance types and offerings, each NodeClass's by name (InstanceTypes), and
// where it stands on each NodeClass (Statuses): the newest version of each that the provider knows, each a
// state.Source, as the overlay client's Source is of a kind's objects. Core's cluster state follows both, as stores
// built on them (state.NewSourceStore), and never asks the provider for instance types otherwise. A source a provider
// builds from a function of the NodeClass is offering.Source.
//
// Each instance type is one entry, its requirements, capacity, overhead and offerings, consistent with itself: core
// applies each entry in one commit, and needs no snapshot across entries. A reader of several entries may see some at
// a newer version than others, and tolerates it.
//
// Consistency: what the provider itself causes is read-your-writes. A provider call that changes an entry, such as a
// Create that finds an offering without capacity or consumes a reservation, or a capacity the provider discovers for
// an instance type, returns only once InstanceTypes has notified the entry, so that its caller's next read of cluster
// state sees the change. What the provider observes, such as its catalog, prices, a zonal shift or a NodeClass's
// status, is eventually consistent: the source notifies it once it's seen it.
//
// Status: a NodeClass's status reports the version of the NodeClass that its entries reflect (ObservedGeneration). A
// source notifies the entries a resolution changes, on InstanceTypes, before the status that reports it, on Statuses,
// so a status that reports a generation is read after every entry of that generation. A NodeClass's entries are never
// dropped for a spec change: a resolution of a new generation replaces them entry by entry, and a failed one keeps
// them. They drop once the NodeClass is gone (Observe with a nil NodeClass).
//
// Every object it returns is shared and immutable: the provider never changes an instance type or an offering once it
// returned it, and returns a new one instead.
type OfferingSource interface {
	// Observe hands the source the newest version of the NodeClass ref names, of a kind GetSupportedNodeClasses
	// returns, or nil once the NodeClass is gone, after which the source drops its entries and status. Core calls it on
	// every change of the NodeClass, its spec or its status, and retries it with backoff while it returns an error, or
	// while the status lags the generation it handed, passing a context with a deadline. The source resolves the
	// NodeClass's instance types from the object, before Observe returns or later, and reports the outcome on
	// Statuses; an error it returns is an outcome the status reports too. The object is the caller's: the source may
	// keep it, and never writes it back to the API server.
	Observe(ctx context.Context, ref v1.NodeClassReference, nodeClass client.Object) error
	// InstanceTypes returns the source's instance types, by NodeClass and name. Its Subscribe notifies each key on the
	// goroutine of the change, after it's visible to Get, and before the provider call that made it returns, holding
	// none of the source's locks. Its HasSynced returns whether every NodeClass the source was handed has a status. It
	// returns the same Source on every call.
	InstanceTypes() state.Source[OfferingKey, *InstanceType]
	// Statuses returns the source's status of each NodeClass, notified as InstanceTypes' entries are, after the
	// entries a resolution changes. It returns the same Source on every call.
	Statuses() state.Source[v1.NodeClassReference, NodeClassStatus]
}
