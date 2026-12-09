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
	"context"
	"iter"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about a NodeClass: the instance type feed's progress on it (FeedProgress).
// Each is a held-only field of the NodeClass's entry (+state:holds), written by its one writer with a write that
// reads no other: it goes with the NodeClass, so a NodeClass recreated under the name never reads its predecessor's.
// Read them with ProgressOf.
//
// +state:derived:store=NodeClass,key=string,object=status.Object
type Derived struct {
	// Published is FeedProgress.Published, held by instancetype.Publisher, through Feed.
	//
	// +state:holds
	Published Generation
	// Attempted is FeedProgress.Attempted, held by instancetype.Publisher, through Feed.
	//
	// +state:holds
	Attempted Generation
	// OverlaysEvaluated is FeedProgress.OverlaysEvaluated, held by the nodeoverlay evaluation, through Evaluations.
	//
	// +state:holds
	OverlaysEvaluated Generation
}

// Generation is a NodeClass generation the feed's progress is at: a held-only field, and the value Set on it.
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
	return FeedProgress{Published: int64(e.Derived.Published), Attempted: int64(e.Derived.Attempted),
		OverlaysEvaluated: int64(e.Derived.OverlaysEvaluated)}
}

// generationHolds are the holds on a held-only field of a NodeClass's entry, held for the NodeClass by its name.
type generationHolds = state.Holds[string, string, status.Object, Derived, Generation]

// Store is the provider's NodeClasses: an object store for each kind GetSupportedNodeClasses returns, keyed by
// name within its kind, and read by the NodeClassReference a NodePool's nodeClassRef holds. The NodeClass objects are
// the store's own, read-only: they aren't API objects of a kind core knows to copy.
type Store struct {
	kinds []*nodeClassKind // bounded: the kinds the provider supports
}

// nodeClassKind is one kind of NodeClass, and its store.
type nodeClassKind struct {
	gk    schema.GroupKind
	store *objectStore
}

// New returns a store for each of the provider's NodeClass kinds, following sources.
func New(clk clock.Clock, sources func(client.Object) *overlay.Source, kinds []status.Object) *Store {
	n := &Store{}
	for _, example := range kinds {
		store := state.NewObjectStore[string, status.Object, Derived](sources(example), state.WithClock(clk))
		n.kinds = append(n.kinds, &nodeClassKind{gk: object.GVK(example).GroupKind(), store: store})
	}
	return n
}

// kind returns the index among the kinds of the kind ref names, or -1 for a kind the provider doesn't support.
func (n *Store) kind(ref v1.NodeClassReference) int {
	for i, k := range n.kinds {
		if k.gk == ref.GroupKind() {
			return i
		}
	}
	return -1
}

// holds returns the holds of field in each kind's store, by the kind's index.
func (n *Store) holds(field state.HoldableField[string, string, status.Object, Derived, Generation]) []*generationHolds {
	return lo.Map(n.kinds, func(k *nodeClassKind, _ int) *generationHolds { return field.Holds(k.store) })
}

// ref returns the reference to the NodeClass of this kind named name.
func (k *nodeClassKind) ref(name string) v1.NodeClassReference {
	return v1.NodeClassReference{Group: k.gk.Group, Kind: k.gk.Kind, Name: name}
}

// Kind is one kind of NodeClass the provider supports: its store's Reader, keyed by name within the kind, for a
// DerivedField from the NodeClasses of each kind, such as a NodeClaim's NodeClassEvaluated.
type Kind struct {
	state.Reader[string, status.Object, Derived]
	k *nodeClassKind
}

// Ref returns the reference to the NodeClass of this kind named name.
func (k Kind) Ref(name string) v1.NodeClassReference { return k.k.ref(name) }

// Kinds returns each kind of NodeClass the provider supports.
func (n *Store) Kinds() []Kind {
	kinds := make([]Kind, len(n.kinds))
	for i, k := range n.kinds {
		kinds[i] = Kind{Reader: k.store.Reader, k: k}
	}
	return kinds
}

// Runnables are each kind's store, which State.Register adds to the manager.
func (n *Store) Runnables() []manager.Runnable {
	runnables := make([]manager.Runnable, len(n.kinds))
	for i, k := range n.kinds {
		runnables[i] = k.store
	}
	return runnables
}

// Close closes each kind's store.
func (n *Store) Close() {
	for _, k := range n.kinds {
		k.store.Close()
	}
}

// Get returns the NodeClass ref names, and whether the store holds it, as a Reader's Get does. The object is the store's
// own with or without client.UnsafeDisableDeepCopy, since a provider's NodeClass has no DeepCopy of the interface's
// type: never change it.
func (n *Store) Get(ref v1.NodeClassReference, opts ...client.GetOption) (Entry, bool) {
	k := n.kind(ref)
	if k < 0 {
		return Entry{}, false
	}
	return n.kinds[k].store.Get(ref.Name, opts...)
}

// Refs returns a reference to the NodeClass of each kind the provider supports named name, as a request by name
// names it.
func (n *Store) Refs(name string) []v1.NodeClassReference {
	refs := make([]v1.NodeClassReference, len(n.kinds))
	for i, k := range n.kinds {
		refs[i] = k.ref(name)
	}
	return refs
}

// List returns every NodeClass the stores hold, by reference. The objects are the stores' own: never change one.
func (n *Store) List() iter.Seq2[v1.NodeClassReference, Entry] {
	return func(yield func(v1.NodeClassReference, Entry) bool) {
		for _, k := range n.kinds {
			for name, e := range k.store.List(client.UnsafeDisableDeepCopy) {
				if !yield(k.ref(name), e) {
					return
				}
			}
		}
	}
}

// Synced returns whether every kind's store has applied its first List.
func (n *Store) Synced() bool {
	for _, k := range n.kinds {
		if !k.store.Synced() {
			return false
		}
	}
	return true
}

// Source wakes on each NodeClass, of every kind, that appears, goes, or whose on changes, folded into one empty
// request as state.Wake folds its sources, for a controller that decides across NodeClasses. It's a state.Wake, so it
// folds into another Wake too.
func (n *Store) Source(on func(v1.NodeClassReference, Entry) any) source.SyncingSource {
	return state.Wake(nil, n.sources(on)...)
}

// NamedSource enqueues each NodeClass, by name, that appears, goes, or whose on changes, of every kind: a request names
// a NodeClass of each kind of that name, for a controller keyed by NodeClass name. Wake can't fold it.
func (n *Store) NamedSource(on func(v1.NodeClassReference, Entry) any) source.SyncingSource {
	return multiSource(n.sources(on))
}

// sources are each kind's store's Source, narrowed to on.
func (n *Store) sources(on func(v1.NodeClassReference, Entry) any) []source.SyncingSource {
	sources := make([]source.SyncingSource, len(n.kinds))
	for i, k := range n.kinds {
		sources[i] = k.store.Source(state.SemanticSubsetOf(k.store.Reader, func(name string, e Entry) any { return on(k.ref(name), e) }))
	}
	return sources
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

// FeedInputs narrows a NodeClass's entry to what FeedStatusOf reads: its generation and the generations the feed
// published and attempted, for a source that wakes as a NodeClass's feed status changes.
func FeedInputs(_ v1.NodeClassReference, e Entry) any {
	if e.Object == nil {
		return nil
	}
	p := ProgressOf(e)
	return [3]int64{e.Object.GetGeneration(), p.Published, p.Attempted}
}

// multiSource starts several sources on one queue, and is synced once each is.
type multiSource []source.SyncingSource

func (m multiSource) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	for _, src := range m {
		if err := src.Start(ctx, queue); err != nil {
			return err
		}
	}
	return nil
}

func (m multiSource) WaitForSync(ctx context.Context) error {
	for _, src := range m {
		if err := src.WaitForSync(ctx); err != nil {
			return err
		}
	}
	return nil
}
