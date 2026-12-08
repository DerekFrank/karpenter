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
	"context"
	"iter"
	"sync"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// NodeClassEntry is a NodeClass's entry: the provider's NodeClass, and the instance type feed's progress on it.
type NodeClassEntry = state.Entry[status.Object, NodeClassDerived]

// NodeClassDerived are the fields derived about a NodeClass.
type NodeClassDerived struct {
	// Progress is the instance type feed's progress record of the NodeClass's name, carried from its kind's progress
	// store. It's the NodeClass's own only while its UID is the NodeClass's: read it with ProgressOf.
	Progress FeedProgress
}

// FeedProgress is the instance type feed's progress on a NodeClass, a plain store's object keyed by the NodeClass's
// name within its kind. It carries the UID of the NodeClass it's of, so a NodeClass recreated under the name never reads
// its predecessor's generations as its own. It's dropped once the NodeClass is gone.
type FeedProgress struct {
	// UID is that of the NodeClass the record is of.
	UID types.UID
	// Published is the NodeClass generation whose instance types the feed last published, recorded by
	// InstanceTypePublisher once every instance type and offering of the set is fed, even an empty set. The NodeClass is
	// synced while it's the NodeClass's generation (Published).
	Published int64
	// Attempted is the NodeClass generation the feed last asked the provider about, recorded by InstanceTypePublisher
	// after every outcome of the ask: a published set, an empty one, a provider error or timeout, or a provider behind
	// the generation. While it's behind the NodeClass's generation the NodeClass is pending; once it's caught up and
	// Published hasn't, the NodeClass failed (FeedStatusOf).
	Attempted int64
	// OverlaysEvaluated is the published generation whose instance types the nodeoverlay controller last matched the
	// NodeOverlays against, recorded through the Adjustments handle. With the NodeOverlay feature gate, a NodePool's
	// instance types aren't synced until it's its NodeClass's Published, so a republish reads as unevaluated until the
	// controller evaluates it.
	OverlaysEvaluated int64
}

// ProgressOf returns the feed's progress on the NodeClass of e: the record of its name if it's of the NodeClass's UID,
// and none otherwise.
func ProgressOf(e NodeClassEntry) FeedProgress {
	if e.Object == nil || e.Derived.Progress.UID != e.Object.GetUID() {
		return FeedProgress{}
	}
	return e.Derived.Progress
}

type nodeClassStore = state.Store[string, status.Object, NodeClassDerived]

type feedProgressEntry = state.Entry[FeedProgress, struct{}]

// NodeClasses are the provider's NodeClasses: an object store for each kind GetSupportedNodeClasses returns, keyed by
// name within its kind, and read by the NodeClassReference a NodePool's nodeClassRef holds. The NodeClass objects are
// the store's own, read-only: they aren't API objects of a kind core knows to copy.
type NodeClasses struct {
	kinds []*nodeClassKind // bounded: the kinds the provider supports
}

// nodeClassKind is one kind of NodeClass, its store, and the store of the feed's progress on each, which a Derive
// carries onto the NodeClass's entry.
type nodeClassKind struct {
	gk    schema.GroupKind
	store *nodeClassStore
	// progress is the feed's progress on each NodeClass of the kind, by name. Its writes are read-modify-writes of a
	// record two writers share, the instance type feed through InstanceTypePublisher and the nodeoverlay controller
	// through Adjustments, and the drop of a gone NodeClass's record, so mu serializes them.
	mu       sync.Mutex
	progress *state.Store[string, FeedProgress, struct{}]
}

// newNodeClasses returns a store for each of the provider's NodeClass kinds, following sources, and the store of the
// feed's progress on each, carried onto the NodeClass's entry.
func newNodeClasses(clk clock.Clock, sources func(client.Object) *overlay.Source, kinds []status.Object) *NodeClasses {
	n := &NodeClasses{}
	for _, example := range kinds {
		k := &nodeClassKind{
			gk:       object.GVK(example).GroupKind(),
			store:    state.NewObjectStore[string, status.Object, NodeClassDerived](sources(example), state.WithClock(clk)),
			progress: state.NewStore[string, FeedProgress, struct{}](),
		}
		state.Derive(k.progress.Reader, k.store,
			func(name string, _ feedProgressEntry) string { return name },
			func(_ string, e feedProgressEntry) state.Value[FeedProgress] {
				return state.Value[FeedProgress]{V: e.Object}
			},
			func(f *NodeClassDerived) *FeedProgress { return &f.Progress })
		// A NodeClass that's gone, or whose name another took, takes its record with it.
		k.store.Subscribe(func(c state.Change[string, status.Object, NodeClassDerived]) {
			if c.Exists {
				return
			}
			k.mu.Lock()
			defer k.mu.Unlock()
			if _, own := k.current(c.Key); !own {
				k.progress.Feed(c.Key, FeedProgress{})
			}
		})
		n.kinds = append(n.kinds, k)
	}
	return n
}

// current returns the progress record of the NodeClass named name, and whether it's the NodeClass's own: the store
// holds the NodeClass, and the record is of its UID. Another record reads as the zero FeedProgress, with the UID of
// the NodeClass the store holds, from which a write starts. Call it with mu held.
func (k *nodeClassKind) current(name string) (FeedProgress, bool) {
	nc, held := k.store.Get(name, client.UnsafeDisableDeepCopy)
	if !held {
		return FeedProgress{}, false
	}
	p, _ := k.progress.Get(name, client.UnsafeDisableDeepCopy)
	if p.Object.UID != nc.Object.GetUID() {
		return FeedProgress{UID: nc.Object.GetUID()}, false
	}
	return p.Object, true
}

// nodeClassResource names a kind of NodeClass in the errors of a write of the feed's progress. Core knows the
// provider's kinds but not their resources, so it names the kind rather than guess its plural.
func nodeClassResource(gk schema.GroupKind) schema.GroupResource {
	return schema.GroupResource{Group: gk.Group, Resource: gk.Kind}
}

// kind returns the kind ref names, or nil for a kind the provider doesn't support.
func (n *NodeClasses) kind(ref v1.NodeClassReference) *nodeClassKind {
	for _, k := range n.kinds {
		if k.gk == ref.GroupKind() {
			return k
		}
	}
	return nil
}

// ref returns the reference to the NodeClass of this kind named name.
func (k *nodeClassKind) ref(name string) v1.NodeClassReference {
	return v1.NodeClassReference{Group: k.gk.Group, Kind: k.gk.Kind, Name: name}
}

// Get returns the NodeClass ref names, and whether the store holds it, as a Reader's Get does. The object is the store's
// own with or without client.UnsafeDisableDeepCopy, since a provider's NodeClass has no DeepCopy of the interface's
// type: never change it.
func (n *NodeClasses) Get(ref v1.NodeClassReference, opts ...client.GetOption) (NodeClassEntry, bool) {
	k := n.kind(ref)
	if k == nil {
		return NodeClassEntry{}, false
	}
	return k.store.Get(ref.Name, opts...)
}

// Refs returns a reference to the NodeClass of each kind the provider supports named name, as a request by name
// names it.
func (n *NodeClasses) Refs(name string) []v1.NodeClassReference {
	refs := make([]v1.NodeClassReference, len(n.kinds))
	for i, k := range n.kinds {
		refs[i] = k.ref(name)
	}
	return refs
}

// List returns every NodeClass the stores hold, by reference. The objects are the stores' own: never change one.
func (n *NodeClasses) List() iter.Seq2[v1.NodeClassReference, NodeClassEntry] {
	return func(yield func(v1.NodeClassReference, NodeClassEntry) bool) {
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
func (n *NodeClasses) Synced() bool {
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
func (n *NodeClasses) Source(on func(v1.NodeClassReference, NodeClassEntry) any) source.SyncingSource {
	return state.Wake(nil, n.sources(on)...)
}

// NamedSource enqueues each NodeClass, by name, that appears, goes, or whose on changes, of every kind: a request names
// a NodeClass of each kind of that name, for a controller keyed by NodeClass name. Wake can't fold it.
func (n *NodeClasses) NamedSource(on func(v1.NodeClassReference, NodeClassEntry) any) source.SyncingSource {
	return multiSource(n.sources(on))
}

// sources are each kind's store's Source, narrowed to on.
func (n *NodeClasses) sources(on func(v1.NodeClassReference, NodeClassEntry) any) []source.SyncingSource {
	sources := make([]source.SyncingSource, len(n.kinds))
	for i, k := range n.kinds {
		sources[i] = k.store.Source(state.SemanticTileOf(k.store.Reader, func(name string, e NodeClassEntry) any { return on(k.ref(name), e) }))
	}
	return sources
}

// Published returns whether the NodeClass's instance types are published for its current generation: the feed has fed
// the set the provider reported for it, which may be empty.
func Published(e NodeClassEntry) bool {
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
func FeedStatusOf(e NodeClassEntry, ok bool) FeedStatus {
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
func FeedInputs(_ v1.NodeClassReference, e NodeClassEntry) any {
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
