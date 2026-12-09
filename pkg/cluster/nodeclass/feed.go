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
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// Feed is the handle of each NodeClass's published and attempted generations, for the instance type publisher
// (instancetype.Publisher), their one writer.
//
//storelint:hydrator
type Feed struct {
	nodeClasses *Stores
	// published and attempted are the holds on each kind's Derived.Published and Attempted, by the kind's index.
	published, attempted []*GenerationHolds
}

// NewFeed returns the handle of the NodeClasses' published and attempted generations, written through published and
// attempted, the holds of Fields.Published and Fields.Attempted in each of n's Kinds, by the kind's index, which its
// writer claimed.
func NewFeed(n *Stores, published, attempted []*GenerationHolds) *Feed {
	return &Feed{nodeClasses: n, published: published, attempted: attempted}
}

// Publish records generation as the published generation of the NodeClass ref names, conditioned on e, the NodeClass's
// entry as the caller read it before it asked the provider, and then as its attempted one. A NodeClass that changed
// since, by UID or resourceVersion, conflicts the published generation's write: Publish returns a Conflict, or a
// NotFound for a NodeClass that's gone, and records nothing. A reader between the two writes sees the generation
// published, whatever it attempted.
func (f *Feed) Publish(ref v1.NodeClassReference, e *Entry, generation int64) error {
	kind, k, ok := f.nodeClasses.Kind(ref)
	if !ok {
		return nil
	}
	gk := kind.GroupKind
	if ProgressOf(*e).Published == generation {
		f.Attempt(ref, generation)
		return nil
	}
	var gone bool
	if _, ok := f.published[k].Set(ref.Name, []string{ref.Name}, Generation(generation), 0,
		func(_ string, cur Entry) bool {
			gone = cur.Object == nil
			return !gone && sameVersion(cur.Object, e.Object)
		}); ok {
		f.Attempt(ref, generation)
		return nil
	}
	if gone {
		return apierrors.NewNotFound(nodeClassResource(gk), ref.Name)
	}
	return apierrors.NewConflict(nodeClassResource(gk), ref.Name, errors.New("the NodeClass changed since it was read"))
}

// Attempt records generation as the generation of the NodeClass ref names that the feed last asked the provider about,
// whatever the outcome, so that the NodeClass is no longer pending at it. It records nothing for a NodeClass that's
// gone.
func (f *Feed) Attempt(ref v1.NodeClassReference, generation int64) {
	_, k, ok := f.nodeClasses.Kind(ref)
	if !ok {
		return
	}
	f.attempted[k].Set(ref.Name, []string{ref.Name}, Generation(generation), 0,
		func(_ string, cur Entry) bool { return cur.Object != nil })
}

// sameVersion returns whether a and b are one version of one NodeClass, by UID and resourceVersion.
func sameVersion(a, b client.Object) bool {
	return a.GetUID() == b.GetUID() && a.GetResourceVersion() == b.GetResourceVersion()
}

// nodeClassResource names a kind of NodeClass in the errors of a write of the feed's progress. Core knows the
// provider's kinds but not their resources, so it names the kind rather than guess its plural.
func nodeClassResource(gk schema.GroupKind) schema.GroupResource {
	return schema.GroupResource{Group: gk.Group, Resource: gk.Kind}
}

// Evaluations is the handle of each NodeClass's OverlaysEvaluated, for the NodeOverlay evaluation
// (nodeoverlay.Controller), its one writer.
//
//storelint:hydrator
type Evaluations struct {
	nodeClasses *Stores
	// overlays are the holds on each kind's Derived.OverlaysEvaluated, by the kind's index.
	overlays []*GenerationHolds
}

// NewEvaluations returns the handle of the NodeClasses' OverlaysEvaluated, written through overlays, the holds of
// Fields.OverlaysEvaluated in each of n's Kinds, by the kind's index, which its writer claimed.
func NewEvaluations(n *Stores, overlays []*GenerationHolds) *Evaluations {
	return &Evaluations{nodeClasses: n, overlays: overlays}
}

// Record records, on each NodeClass's entry, the published generation evaluated holds for it, the one whose instance
// types the NodeOverlays were matched against, or zero for one that wasn't evaluated. A NodeClass's overlays are
// evaluated while that's its published generation, so a republish reads as unevaluated until it's evaluated again.
func (v *Evaluations) Record(evaluated map[v1.NodeClassReference]int64) {
	for i, k := range v.nodeClasses.kinds {
		for name := range k.Store.List(client.UnsafeDisableDeepCopy) {
			evaluate(v.overlays[i], name, evaluated[k.Ref(name)])
		}
	}
}

// evaluate records done as the published generation whose instance types the overlays were evaluated against for the
// NodeClass named name, if the store still holds it, on overlays.
func evaluate(overlays *GenerationHolds, name string, done int64) {
	if done == 0 {
		overlays.Release(name)
		return
	}
	overlays.Set(name, []string{name}, Generation(done), 0, func(_ string, e Entry) bool { return e.Object != nil })
}
