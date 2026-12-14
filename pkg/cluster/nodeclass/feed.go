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

	"github.com/awslabs/operatorpkg/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// Feed is the handle of each NodeClass's published and attempted generations, for the instance type publisher
// (instancetype.Publisher), their one writer.
//
//storelint:hydrator
type Feed struct {
	nodeClasses *Stores
}

// NewFeed returns the handle of the NodeClasses' published and attempted generations, noted through each of n's
// Kinds' Writers.Published and Writers.Attempted.
func NewFeed(n *Stores) *Feed {
	return &Feed{nodeClasses: n}
}

// Publish records generation as the published generation of the NodeClass ref names, conditioned on e, the NodeClass's
// entry as the caller read it before it asked the provider, and then as its attempted one. A NodeClass that changed
// since, by UID or resourceVersion (publishedInputs), refuses the published generation's jot: Publish returns a
// Conflict, or a NotFound for a NodeClass that's gone, and records nothing. A reader between the two writes sees the generation
// published, whatever it attempted.
func (f *Feed) Publish(ref v1.NodeClassReference, e *Entry, generation int64) error {
	kind, _, ok := f.nodeClasses.Kind(ref)
	if !ok {
		return nil
	}
	gk := kind.GroupKind
	if ProgressOf(*e).Published == generation {
		f.Attempt(ref, generation)
		return nil
	}
	if _, ok := kind.Writers.Published.Jot(ref.Name, Generation(generation), state.Since(*e)); ok {
		f.Attempt(ref, generation)
		return nil
	}
	if _, held := kind.Store.Get(ref.Name); !held {
		return apierrors.NewNotFound(nodeClassResource(gk), ref.Name)
	}
	return apierrors.NewConflict(nodeClassResource(gk), ref.Name, errors.New("the NodeClass changed since it was read"))
}

// Attempt records generation as the generation of the NodeClass ref names that the feed last asked the provider about,
// whatever the outcome, so that the NodeClass is no longer pending at it. It records nothing for a NodeClass that's
// gone.
func (f *Feed) Attempt(ref v1.NodeClassReference, generation int64) {
	kind, _, ok := f.nodeClasses.Kind(ref)
	if !ok {
		return
	}
	kind.Writers.Attempted.Jot(ref.Name, Generation(generation))
}

// publishedInputs are what invalidates a published generation: the NodeClass, by UID and resourceVersion, so that a
// generation published from instance types the provider computed for a NodeClass that has changed since lands nowhere.
//
// +state:equal
type publishedInputs struct {
	UID             types.UID
	ResourceVersion string
}

func publishedInputsOf(e Entry) publishedInputs {
	return publishedInputs{UID: e.Object.GetUID(), ResourceVersion: e.Object.GetResourceVersion()}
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
}

// NewEvaluations returns the handle of the NodeClasses' OverlaysEvaluated, noted through each of n's Kinds'
// Writers.OverlaysEvaluated.
func NewEvaluations(n *Stores) *Evaluations {
	return &Evaluations{nodeClasses: n}
}

// Record records, on each NodeClass's entry, the published generation evaluated has for it, the one whose instance
// types the NodeOverlays were matched against, or zero for one that wasn't evaluated. A NodeClass's overlays are
// evaluated while that's its published generation, so a republish reads as unevaluated until it's evaluated again.
func (v *Evaluations) Record(evaluated map[v1.NodeClassReference]int64) {
	for _, k := range v.nodeClasses.kinds {
		for name := range k.Store.List() {
			evaluate(k.Writers.OverlaysEvaluated, name, evaluated[k.Ref(name)])
		}
	}
}

// evaluate records done as the published generation whose instance types the overlays were evaluated against for the
// NodeClass named name, if the store still holds it, on overlays, zero clearing it.
func evaluate(overlays *GenerationNotetaker, name string, done int64) {
	overlays.Jot(name, Generation(done))
}
