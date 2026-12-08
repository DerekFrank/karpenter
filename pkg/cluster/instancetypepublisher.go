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
	"errors"

	"github.com/samber/lo"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/state"
)

// InstanceTypePublisher is the handle of the instance type and offering stores, and of each NodeClass's published and
// attempted generations, for the instance type feed (pkg/controllers/nodeclass/instancetypes), their one writer.
type InstanceTypePublisher struct {
	instanceTypes *InstanceTypes
	nodeClasses   *NodeClasses
}

func newInstanceTypePublisher(instanceTypes *InstanceTypes, nodeClasses *NodeClasses) *InstanceTypePublisher {
	return &InstanceTypePublisher{instanceTypes: instanceTypes, nodeClasses: nodeClasses}
}

// Publish makes set the instance types and offerings of the NodeClass ref names, entry by entry (see publish), then
// records set's generation as the NodeClass's published generation, conditioned on e, the NodeClass's entry as the
// caller read it before it asked the provider, and then as its attempted one. A NodeClass that changed since, by UID
// or resourceVersion, conflicts the published generation's write: Publish returns a Conflict, or a NotFound for a
// NodeClass that's gone, and records nothing, and the caller requeues, recomputing from the NodeClass as it is now. The
// entries are published either way. A reader between the two writes sees the generation published, whatever it
// attempted.
func (p *InstanceTypePublisher) Publish(ref v1.NodeClassReference, e *NodeClassEntry, set cloudprovider.InstanceTypeSet) error {
	p.instanceTypes.publish(ref, set)
	k := p.nodeClasses.kind(ref)
	if k == nil {
		return nil
	}
	if ProgressOf(*e).Published == set.ObservedGeneration {
		p.Attempt(ref, set.ObservedGeneration)
		return nil
	}
	var gone bool
	if _, ok := k.published.Set(ref.Name, []string{ref.Name}, state.Value[int64]{V: set.ObservedGeneration}, 0,
		func(_ string, cur NodeClassEntry) bool {
			gone = cur.Object == nil
			return !gone && sameVersion(cur.Object, e.Object)
		}); ok {
		p.Attempt(ref, set.ObservedGeneration)
		return nil
	}
	if gone {
		return apierrors.NewNotFound(nodeClassResource(k.gk), ref.Name)
	}
	return apierrors.NewConflict(nodeClassResource(k.gk), ref.Name, errors.New("the NodeClass changed since it was read"))
}

// sameVersion returns whether a and b are one version of one NodeClass, by UID and resourceVersion.
func sameVersion(a, b client.Object) bool {
	return a.GetUID() == b.GetUID() && a.GetResourceVersion() == b.GetResourceVersion()
}

// Attempt records generation as the generation of the NodeClass ref names that the feed last asked the provider about,
// whatever the outcome, so that the NodeClass is no longer pending at it: with the published generation for a set, and
// on its own for a provider error, a timeout, or a provider behind the generation. It records nothing for a NodeClass
// that's gone.
func (p *InstanceTypePublisher) Attempt(ref v1.NodeClassReference, generation int64) {
	k := p.nodeClasses.kind(ref)
	if k == nil {
		return
	}
	k.attempted.Set(ref.Name, []string{ref.Name}, state.Value[int64]{V: generation}, 0,
		func(_ string, cur NodeClassEntry) bool { return cur.Object != nil })
}

// Drop drops the instance types and offerings of a NodeClass that's gone. Its published generation went with it.
func (p *InstanceTypePublisher) Drop(ref v1.NodeClassReference) {
	p.instanceTypes.publish(ref, cloudprovider.InstanceTypeSet{})
}

// publish makes set the NodeClass's instance types and offerings, entry by entry, as an informer's relist does: it
// feeds each instance type and offering the set adds or changes, then drops each the set no longer has, offerings
// before their instance types, by feeding the zero entry: an instance type's offering entries are those of the
// instance type it replaces, which the feed fed with it. Each entry carries the set's generation. An entry equal to
// the one the store holds, by what the provider reports, is left as it is: it changes nothing and notifies no one, and
// keeps what the stored instance type caches about itself; an instance type equal to the stored one at the same
// generation has equal offerings, which it doesn't visit. There's no atomicity across entries: a reader meanwhile sees
// each entry at the old set or the new.
func (i *InstanceTypes) publish(ref v1.NodeClassReference, set cloudprovider.InstanceTypeSet) {
	gen := set.ObservedGeneration
	names := make(map[string]struct{}, len(set.Items))
	// changed are the instance types whose offerings the set may change, with the offerings the store held for each,
	// those of its stored object, and the keys of the set's.
	type offerings struct {
		was  cloudprovider.Offerings
		keys map[OfferingKey]struct{}
	}
	changed := map[InstanceTypeKey]offerings{}
	for _, it := range set.Items {
		if it == nil {
			continue
		}
		key := InstanceTypeKey{NodeClass: ref, Name: it.Name}
		names[it.Name] = struct{}{}
		cur, _ := i.store.Get(key, client.UnsafeDisableDeepCopy)
		next := InstanceType{InstanceType: it, Generation: gen}
		if equalInstanceTypes(cur.Object.InstanceType, it) {
			if cur.Object.Generation == gen {
				continue
			}
			next.InstanceType = cur.Object.InstanceType
		}
		keys := make(map[OfferingKey]struct{}, len(it.Offerings))
		changed[key] = offerings{keys: keys}
		if cur.Object.InstanceType != nil {
			changed[key] = offerings{keys: keys, was: cur.Object.Offerings}
		}
		i.store.Feed(key, next)
		for _, o := range it.Offerings {
			okey := OfferingKeyOf(key, o)
			keys[okey] = struct{}{}
			cur, _ := i.offerings.Get(okey, client.UnsafeDisableDeepCopy)
			next := Offering{Offering: o, Generation: gen}
			if equalOfferings(cur.Object.Offering, o) {
				next.Offering = cur.Object.Offering
			}
			if next != cur.Object {
				i.offerings.Feed(okey, next)
			}
		}
	}
	for key, e := range i.byNodeClass.List(ref, client.UnsafeDisableDeepCopy) {
		if _, kept := names[key.Name]; !kept {
			changed[key] = offerings{was: e.Object.Offerings}
		}
	}
	for key, o := range changed {
		for _, was := range o.was {
			if okey := OfferingKeyOf(key, was); !lo.HasKey(o.keys, okey) {
				i.offerings.Feed(okey, Offering{})
			}
		}
		if _, kept := names[key.Name]; !kept {
			i.store.Feed(key, InstanceType{})
		}
	}
}
