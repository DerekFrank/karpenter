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

package instancetype

import (
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

// Publisher is the handle of the instance type and offering stores, and, through nodeclass.Feed, of each NodeClass's
// published and attempted generations, for the instance type feed (Controller), their one writer.
//
//storelint:hydrator
type Publisher struct {
	instanceTypes *Stores
	feed          *nodeclass.Feed
}

// NewPublisher returns the handle of the instance type and offering stores and of the NodeClasses' feed progress.
func NewPublisher(instanceTypes *Stores, feed *nodeclass.Feed) *Publisher {
	return &Publisher{instanceTypes: instanceTypes, feed: feed}
}

// Publish makes set the instance types and offerings of the NodeClass ref names, entry by entry (see publish), then
// records set's generation as the NodeClass's published generation, conditioned on e, the NodeClass's entry as the
// caller read it before it asked the provider, and then as its attempted one (nodeclass.Feed.Publish). A NodeClass
// that changed since, by UID or resourceVersion, conflicts the published generation's write: Publish returns a
// Conflict, or a NotFound for a NodeClass that's gone, and records nothing, and the caller requeues, recomputing from
// the NodeClass as it is now. The entries are published either way.
func (p *Publisher) Publish(ref v1.NodeClassReference, e *nodeclass.Entry, set cloudprovider.InstanceTypeSet) error {
	publish(p.instanceTypes, ref, set)
	return p.feed.Publish(ref, e, set.ObservedGeneration)
}

// Attempt records generation as the generation of the NodeClass ref names that the feed last asked the provider about,
// whatever the outcome, so that the NodeClass is no longer pending at it: with the published generation for a set, and
// on its own for a provider error, a timeout, or a provider behind the generation. It records nothing for a NodeClass
// that's gone.
func (p *Publisher) Attempt(ref v1.NodeClassReference, generation int64) {
	p.feed.Attempt(ref, generation)
}

// Drop drops the instance types and offerings of a NodeClass that's gone. Its published generation went with it.
func (p *Publisher) Drop(ref v1.NodeClassReference) {
	publish(p.instanceTypes, ref, cloudprovider.InstanceTypeSet{})
}

// publish makes set the NodeClass's instance types and offerings, entry by entry, as an informer's relist does: it
// feeds each instance type and offering the set adds or changes, then drops each the set no longer has, offerings
// before their instance types, by feeding the zero entry: an instance type's offering entries are those of the
// instance type it replaces, which the feed fed with it. Each entry carries the set's generation. An entry equal to
// the one the store holds, by what the provider reports, is left as it is: it changes nothing and notifies no one, and
// keeps what the stored instance type caches about itself; an instance type equal to the stored one at the same
// generation has equal offerings, which it doesn't visit. There's no atomicity across entries: a reader meanwhile sees
// each entry at the old set or the new.
func publish(i *Stores, ref v1.NodeClassReference, set cloudprovider.InstanceTypeSet) {
	gen := set.ObservedGeneration
	names := make(map[string]struct{}, len(set.Items))
	// changed are the instance types whose offerings the set may change, with the offerings the store held for each,
	// those of its stored object, and the keys of the set's.
	type offerings struct {
		was  cloudprovider.Offerings
		keys map[OfferingKey]struct{}
	}
	changed := map[Key]offerings{}
	for _, it := range set.Items {
		if it == nil {
			continue
		}
		key := Key{NodeClass: ref, Name: it.Name}
		names[it.Name] = struct{}{}
		cur, _ := i.InstanceTypes.Get(key, client.UnsafeDisableDeepCopy)
		next := Object{InstanceType: it, Generation: gen}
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
		i.InstanceTypes.Feed(key, next)
		for _, o := range it.Offerings {
			okey := OfferingKeyOf(key, o)
			keys[okey] = struct{}{}
			cur, _ := i.Offerings.Get(okey, client.UnsafeDisableDeepCopy)
			next := Offering{Offering: o, Generation: gen}
			if equalOfferings(cur.Object.Offering, o) {
				next.Offering = cur.Object.Offering
			}
			if next != cur.Object {
				i.Offerings.Feed(okey, next)
			}
		}
	}
	for key, e := range byNodeClass.List(i.InstanceTypes.Reader, ref, client.UnsafeDisableDeepCopy) {
		if _, kept := names[key.Name]; !kept {
			changed[key] = offerings{was: e.Object.Offerings}
		}
	}
	for key, o := range changed {
		for _, was := range o.was {
			if okey := OfferingKeyOf(key, was); !lo.HasKey(o.keys, okey) {
				i.Offerings.Feed(okey, Offering{})
			}
		}
		if _, kept := names[key.Name]; !kept {
			i.InstanceTypes.Feed(key, Object{})
		}
	}
}
