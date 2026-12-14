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

// Derived are the fields derived about a NodeClass: none, since the instance type feed's progress on it (FeedProgress)
// is in its Notes.
//
// +state:derived:store=NodeClass,key=string,object=status.Object,notes=Notes
type Derived struct{}

// Notes are the instance type feed's progress on a NodeClass (FeedProgress). Each is a note field of the NodeClass's
// entry (+state:notes), written by its one writer with a write that reads no other: it goes with the NodeClass, so a
// NodeClass recreated under the name never reads its predecessor's. Read them with ProgressOf.
type Notes struct {
	// Published is FeedProgress.Published, noted by instancetype.Publisher, through Feed.
	//
	// +state:notes
	Published Generation
	// Attempted is FeedProgress.Attempted, noted by instancetype.Publisher, through Feed.
	//
	// +state:notes
	Attempted Generation
	// OverlaysEvaluated is FeedProgress.OverlaysEvaluated, noted by the nodeoverlay evaluation, through Evaluations.
	//
	// +state:notes
	OverlaysEvaluated Generation
}

// Generation is a NodeClass generation the feed's progress is at: a note field, and the value jotted on it.
type Generation int64

// Update returns g, which sets the field, as a state.Value does.
func (g Generation) Update(Generation, Generation) Generation { return g }

// Equal compares the generations.
func (g Generation) Equal(o Generation) bool { return g == o }

// Covers returns whether g is a generation.
func (g Generation) Covers(Generation) bool { return g != 0 }

// FeedProgress is the instance type feed's progress on a NodeClass, read from its entry with ProgressOf.
type FeedProgress struct {
	// Published is the NodeClass generation whose instance types the feed last published, recorded by
	// instancetype.Publisher once every instance type and offering of the set is fed, even an empty set. The NodeClass is
	// synced while it's the NodeClass's generation (Published).
	Published int64
	// Attempted is the NodeClass generation the feed last asked the provider about, recorded by instancetype.Publisher
	// after every outcome of the ask: a published set, an empty one, a provider error or timeout, or a provider behind
	// the generation. While it's behind the NodeClass's generation the NodeClass is pending; once it's caught up and
	// Published hasn't, the NodeClass failed (FeedStatusOf).
	Attempted int64
	// OverlaysEvaluated is the published generation whose instance types the NodeOverlay evaluation last matched the
	// NodeOverlays against, recorded through Evaluations. With the NodeOverlay feature gate, a NodePool's
	// instance types aren't synced until it's its NodeClass's Published, so a republish reads as unevaluated until the
	// controller evaluates it.
	OverlaysEvaluated int64
}

// ProgressOf returns the feed's progress on the NodeClass of e.
func ProgressOf(e Entry) FeedProgress {
	return FeedProgress{Published: int64(e.Notes.Published), Attempted: int64(e.Notes.Attempted),
		OverlaysEvaluated: int64(e.Notes.OverlaysEvaluated)}
}

// GenerationNotetaker is the writer of a note field of a NodeClass's entry, noted for the NodeClass by its name.
type GenerationNotetaker = state.Notetaker[string, string, status.Object, Derived, Notes, Generation]

// Writers are the writers of one kind's NodeClasses' note fields, each field's one writer, which New attaches to the
// kind's store.
type Writers struct {
	// Published and Attempted write the feed's progress, for instancetype.Publisher (Feed).
	Published, Attempted *GenerationNotetaker
	// OverlaysEvaluated writes the NodeOverlay evaluation's progress, for the nodeoverlay evaluation (Evaluations).
	OverlaysEvaluated *GenerationNotetaker
}

// Stores are the provider's NodeClasses: an object store for each kind GetSupportedNodeClasses returns, keyed by name
// within its kind, and read by the NodeClassReference a NodePool's nodeClassRef holds. The NodeClass objects are the
// stores' own, read-only: they aren't API objects of a kind core knows to copy.
type Stores struct {
	kinds []Kind
}

// Kind is one kind of NodeClass the provider supports, and its store, keyed by name within the kind, for a
// Deriver from the NodeClasses of each kind, such as a NodeClaim's NodeClassEvaluated, and the Writers of its store's
// note fields.
type Kind struct {
	Store     *Store
	GroupKind schema.GroupKind
	Writers   Writers
}

// Ref returns the reference to the NodeClass of this kind named name.
func (k Kind) Ref(name string) v1.NodeClassReference {
	return v1.NodeClassReference{Group: k.GroupKind.Group, Kind: k.GroupKind.Kind, Name: name}
}

// New returns a store for each of the provider's NodeClass kinds, following sources, with the Writers of its note
// fields on its Kind.
//
// The store is one kind of NodeClass's object store, keyed by name within the kind.
//
//statelint:builder
func New(g *state.Gate, clk clock.Clock, sources func(client.Object) *overlay.Source, kinds []status.Object) *Stores {
	n := &Stores{}
	for _, example := range kinds {
		w := Writers{Published: state.NotetakerOf(Fields.Published), Attempted: state.NotetakerOf(Fields.Attempted),
			OverlaysEvaluated: state.NotetakerOf(Fields.OverlaysEvaluated)}
		store := state.NewObjectStore[string, status.Object, Derived, Notes](sources(example), g, state.WithName(object.GVK(example).Kind),
			state.WithClock(clk), state.WithNotetaker(w.Published), state.WithNotetaker(w.Attempted),
			state.WithNotetaker(w.OverlaysEvaluated))
		n.kinds = append(n.kinds, Kind{Store: store, GroupKind: object.GVK(example).GroupKind(), Writers: w})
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

// Published returns whether the NodeClass's instance types are published for its current generation: the feed has fed
// the set the provider reported for it, which may be empty.
func Published(e Entry) bool {
	published := ProgressOf(e).Published
	return e.Object != nil && published != 0 && published == e.Object.GetGeneration()
}

// FeedStatus is where the instance type feed stands on a NodeClass's current generation.
type FeedStatus int

const (
	// FeedPublished is a NodeClass whose instance types are published for its current generation (Published).
	FeedPublished FeedStatus = iota
	// FeedPending is a NodeClass the feed hasn't yet asked the provider about at its current generation: Attempted is
	// behind its generation.
	FeedPending
	// FeedFailed is a NodeClass the feed asked the provider about at its current generation without publishing it:
	// Attempted is its generation and Published isn't, after a provider error or timeout, or a provider behind it.
	FeedFailed
	// FeedMissing is a NodeClass the stores don't hold, of a kind the provider doesn't support or that doesn't exist:
	// the feed has nothing to ask about until it appears.
	FeedMissing
)

// FeedStatusOf returns where the feed stands on the NodeClass of e, which the store held if ok.
func FeedStatusOf(e Entry, ok bool) FeedStatus {
	switch {
	case !ok || e.Object == nil:
		return FeedMissing
	case Published(e):
		return FeedPublished
	case ProgressOf(e).Attempted < e.Object.GetGeneration():
		return FeedPending
	default:
		return FeedFailed
	}
}

// FeedInputs narrows a NodeClass's entry to what FeedStatusOf and, with the NodeOverlay feature gate, the instance types'
// FeedStatus read: its generation and the generations the feed published and attempted and its NodeOverlays were
// evaluated at, for a source that wakes as a NodeClass's feed status changes.
func FeedInputs(_ v1.NodeClassReference, e Entry) FeedWake {
	if e.Object == nil {
		return FeedWake{}
	}
	p := ProgressOf(e)
	return FeedWake{Exists: true, Generation: e.Object.GetGeneration(), Published: p.Published, Attempted: p.Attempted,
		OverlaysEvaluated: p.OverlaysEvaluated}
}

// FeedWake is what FeedInputs reads of a NodeClass's entry: whether it has an object, its generation, and the generations
// the feed published and attempted and its NodeOverlays were evaluated at.
//
// +state:equal
type FeedWake struct {
	Exists            bool
	Generation        int64
	Published         int64
	Attempted         int64
	OverlaysEvaluated int64
}
