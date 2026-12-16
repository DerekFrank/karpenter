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

package nodeclass

import (
	"iter"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// Derived are the fields derived about a NodeClass: none.
//
// +state:derived:store=NodeClass,key=string,object=status.Object
type Derived struct{}

// Stores are the provider's NodeClasses: an object store for each kind GetSupportedNodeClasses returns, keyed by name
// within its kind, and read by the NodeClassReference a NodePool's nodeClassRef holds. The NodeClass objects are the
// stores' own, read-only: they aren't API objects of a kind core knows to copy.
type Stores struct {
	kinds []Kind
}

// Kind is one kind of NodeClass the provider supports, and its store, keyed by name within the kind.
type Kind struct {
	Store     *Store
	GroupKind schema.GroupKind
}

// Ref returns the reference to the NodeClass of this kind named name.
func (k Kind) Ref(name string) v1.NodeClassReference {
	return v1.NodeClassReference{Group: k.GroupKind.Group, Kind: k.GroupKind.Kind, Name: name}
}

// New returns a store for each of the provider's NodeClass kinds, following sources.
//
// The store is one kind of NodeClass's object store, keyed by name within the kind.
//
//statelint:builder
func New(g *state.Gate, clk clock.Clock, sources func(client.Object) *overlay.Source, kinds []status.Object) *Stores {
	n := &Stores{}
	for _, example := range kinds {
		store := state.NewObjectStore[string, status.Object, Derived, struct{}](sources(example), g, state.WithName(object.GVK(example).Kind),
			state.WithClock(clk))
		n.kinds = append(n.kinds, Kind{Store: store, GroupKind: object.GVK(example).GroupKind()})
	}
	return n
}

// Kinds returns each kind of NodeClass the provider supports, in the provider's order.
func (n *Stores) Kinds() []Kind { return n.kinds }

// Kind returns the kind of NodeClass ref names, its index among Kinds, and whether the provider supports it.
func (n *Stores) Kind(ref v1.NodeClassReference) (Kind, int, bool) {
	for i, k := range n.kinds {
		if k.GroupKind == ref.GroupKind() {
			return k, i, true
		}
	}
	return Kind{}, -1, false
}

// Get returns the NodeClass ref names, and whether the stores hold it, as a Reader's Get does. The object is the
// store's own: never change it.
func Get(n *Stores, ref v1.NodeClassReference) (Entry, bool) {
	k, _, ok := n.Kind(ref)
	if !ok {
		return Entry{}, false
	}
	return k.Store.Get(ref.Name)
}

// Refs returns a reference to the NodeClass of each kind the provider supports named name, as a request by name
// names it.
func Refs(n *Stores, name string) []v1.NodeClassReference {
	refs := make([]v1.NodeClassReference, len(n.kinds))
	for i, k := range n.kinds {
		refs[i] = k.Ref(name)
	}
	return refs
}

// List returns every NodeClass the stores hold, by reference. The objects are the stores' own: never change one.
func List(n *Stores) iter.Seq2[v1.NodeClassReference, Entry] {
	return func(yield func(v1.NodeClassReference, Entry) bool) {
		for _, k := range n.kinds {
			for name, e := range k.Store.List() {
				if !yield(k.Ref(name), e) {
					return
				}
			}
		}
	}
}

// Source wakes on each NodeClass, of every kind, that appears, goes, or whose on changes, folded into one empty
// request as state.WakeSource folds its sources, for a controller that decides across NodeClasses. It's a state.WakeSource, so it
// folds into another Wake too.
func Source[T state.Equaler[T]](n *Stores, on func(v1.NodeClassReference, Entry) T) source.SyncingSource {
	return state.WakeSource(nil, sources(n, on)...)
}

// NamedSources are each kind's store's Source, which enqueues each NodeClass, by name, that appears, goes, or whose on
// changes: a request names a NodeClass of each kind of that name, for a controller keyed by NodeClass name, which
// watches each source, and whose workqueue folds a name more than one enqueues. With mapTo, each request is enqueued as
// the requests mapTo maps it to, as a store's Source with mapTo enqueues them. Wake can't fold them.
func NamedSources[T state.Equaler[T]](n *Stores, on func(v1.NodeClassReference, Entry) T, mapTo ...func(reconcile.Request) []reconcile.Request) []source.SyncingSource {
	return sources(n, on, mapTo...)
}

// sources are each kind's store's Source, narrowed to on, with mapTo.
func sources[T state.Equaler[T]](n *Stores, on func(v1.NodeClassReference, Entry) T, mapTo ...func(reconcile.Request) []reconcile.Request) []source.SyncingSource {
	srcs := make([]source.SyncingSource, len(n.kinds))
	for i, k := range n.kinds {
		srcs[i] = k.Store.Source(state.SubsetOf(k.Store.Reader, func(name string, e Entry) T { return on(k.Ref(name), e) }), mapTo...)
	}
	return srcs
}
