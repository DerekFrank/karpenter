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

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
)

// NodeClassEntry is a NodeClass's entry: the provider's NodeClass, the NodePools that reference it, and the generation
// of it whose instance types the feed published.
type NodeClassEntry = state.Entry[status.Object, NodeClassFields, NodeClassIntent]

// NodeClassFields are the fields derived about a NodeClass.
type NodeClassFields struct {
	// NodePools counts the NodePools whose nodeClassRef references the NodeClass, from the NodePool store, until they're
	// gone. The feed asks the provider only about a NodeClass a NodePool references.
	NodePools int
}

// NodeClassIntent is what Karpenter decided about a NodeClass. It drops with the NodeClass.
type NodeClassIntent struct {
	// Published is the NodeClass generation whose instance types the feed last published, written through the feed's
	// published handle once every instance type and offering of the set is fed, even an empty set. The NodeClass is
	// synced while it's the NodeClass's generation (Published).
	Published state.Intended[int64]
	// Attempted is the NodeClass generation the feed last asked the provider about, written through the feed's attempted
	// handle after every outcome of the ask: a published set, an empty one, a provider error or timeout, or a provider
	// behind the generation. While it's behind the NodeClass's generation the NodeClass is pending; once it's caught up
	// and Published hasn't, the NodeClass failed (FeedStatusOf).
	Attempted state.Intended[int64]
	// OverlaysEvaluated is the published generation whose instance types the nodeoverlay controller last matched the
	// NodeOverlays against, written through the Adjustments handle. With the NodeOverlay feature gate, a NodePool's
	// instance types aren't synced until it's its NodeClass's Published, so a republish reads as unevaluated until the
	// controller evaluates it.
	OverlaysEvaluated state.Intended[int64]
}

type nodeClassStore = state.Store[string, status.Object, NodeClassFields, NodeClassIntent]

// NodeClasses are the provider's NodeClasses: an object store for each kind GetSupportedNodeClasses returns, keyed by
// name within its kind, and read by the NodeClassReference a NodePool's nodeClassRef holds. The NodeClass objects are
// the store's own, read-only: they aren't API objects of a kind core knows to copy.
type NodeClasses struct {
	kinds []*nodeClassKind // bounded: the kinds the provider supports
}

// nodeClassKind is one kind of NodeClass, its store, and the handles of the intent on its entries.
type nodeClassKind struct {
	gk    schema.GroupKind
	store *nodeClassStore
	// published and attempted are the handles of the published and attempted generations, each the instance type
	// feed's alone, which it holds through InstanceTypePublisher.
	published *state.Intent[string, status.Object, NodeClassFields, NodeClassIntent, int64]
	attempted *state.Intent[string, status.Object, NodeClassFields, NodeClassIntent, int64]
	// evaluated is the handle of the overlay evaluation, which the Adjustments handle holds.
	evaluated *state.Intent[string, status.Object, NodeClassFields, NodeClassIntent, int64]
}

// newNodeClasses returns a store for each of the provider's NodeClass kinds, following sources, with the count of the
// NodePools that reference each NodeClass.
func newNodeClasses(clk clock.Clock, sources Sources, kinds []status.Object, nodePools *NodePools) *NodeClasses {
	n := &NodeClasses{}
	for _, example := range kinds {
		store := state.NewObjectStore[string, status.Object, NodeClassFields, NodeClassIntent](sources(example), state.WithClock(clk))
		gk := object.GVK(example).GroupKind()
		state.Derive(nodePools.Reader, store,
			func(_ string, e NodePoolEntry) string {
				if ref := e.Object.Spec.Template.Spec.NodeClassRef; ref != nil && ref.GroupKind() == gk {
					return ref.Name
				}
				return ""
			},
			func(string, NodePoolEntry) state.Count { return 1 },
			func(f *NodeClassFields) *int { return &f.NodePools }, state.FromObject())
		n.kinds = append(n.kinds, &nodeClassKind{
			gk:    gk,
			store: store,
			published: intent.New(store, nodeClassResource(gk), metrics.NodeClassIntentStore, metrics.PublishedIntentField,
				func(i *NodeClassIntent) *state.Intended[int64] { return &i.Published }),
			attempted: intent.New(store, nodeClassResource(gk), metrics.NodeClassIntentStore, metrics.AttemptedIntentField,
				func(i *NodeClassIntent) *state.Intended[int64] { return &i.Attempted }),
			evaluated: intent.New(store, nodeClassResource(gk), metrics.NodeClassIntentStore, metrics.OverlaysEvaluatedIntentField,
				func(i *NodeClassIntent) *state.Intended[int64] { return &i.OverlaysEvaluated }),
		})
	}
	return n
}

// nodeClassResource names a kind of NodeClass in the errors of an Update of its intent. Core knows the provider's kinds
// but not their resources, so it names the kind rather than guess its plural.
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

// Get returns the NodeClass ref names, and whether the store holds it, as a Reader's Get does: its Intent is a copy,
// unless client.UnsafeDisableDeepCopy, for a caller that writes it through its handle. The object is the store's own
// either way, since a provider's NodeClass has no DeepCopy of the interface's type: never change it.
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
		sources[i] = k.store.Source(func(name string, e NodeClassEntry) any { return on(k.ref(name), e) })
	}
	return sources
}

// Published returns whether the NodeClass's instance types are published for its current generation: the feed has fed
// the set the provider reported for it, which may be empty.
func Published(e NodeClassEntry) bool {
	return e.Object != nil && e.Intent.Published.Value != 0 && e.Intent.Published.Value == e.Object.GetGeneration()
}

// FeedStatus is where the instance type feed stands on a NodeClass's current generation.
type FeedStatus int

const (
	// FeedPublished is a NodeClass whose instance types are published for its current generation (Published).
	FeedPublished FeedStatus = iota
	// FeedPending is a NodeClass the feed hasn't yet asked the provider about at its current generation: Attempted is
	// behind its generation. A NodeClass no NodePool referenced is pending once one does, until the feed runs.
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
	case e.Intent.Attempted.Value < e.Object.GetGeneration():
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
	return [3]int64{e.Object.GetGeneration(), e.Intent.Published.Value, e.Intent.Attempted.Value}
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
