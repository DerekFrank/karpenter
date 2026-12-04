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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/state"
)

// InstanceTypePublisher is the handle of the instance type and offering stores, and of each NodeClass's published
// generation, for the instance type feed (pkg/controllers/nodeclass/instancetypes), their one writer.
type InstanceTypePublisher struct {
	instanceTypes *InstanceTypes
	nodeClasses   *NodeClasses
}

func newInstanceTypePublisher(instanceTypes *InstanceTypes, nodeClasses *NodeClasses) *InstanceTypePublisher {
	return &InstanceTypePublisher{instanceTypes: instanceTypes, nodeClasses: nodeClasses}
}

// Publish makes set the instance types and offerings of the NodeClass ref names, entry by entry (see publish), then
// records set's generation as the NodeClass's published generation with an Update of e, the NodeClass's entry as the
// caller read it, with a copy, before it asked the provider. A NodeClass that changed since conflicts it, as does
// another write of the field: Publish returns the Update's error, for which apierrors.IsConflict or IsNotFound is true,
// and the caller requeues, recomputing from the NodeClass as it is now. The entries are published either way.
func (p *InstanceTypePublisher) Publish(ref v1.NodeClassReference, e *NodeClassEntry, set cloudprovider.InstanceTypeSet) error {
	p.instanceTypes.publish(ref, set)
	if e.Intent.Published.Value == set.ObservedGeneration {
		return nil
	}
	e.Intent.Published = state.Intended[int64]{Value: set.ObservedGeneration}
	return p.update(ref, e)
}

// Drop drops the instance types and offerings of a NodeClass that's gone or that no NodePool references, and clears
// its published generation, so that a NodePool that comes to reference it waits for its next publish. It returns a
// conflict of the clear, for the caller to requeue.
func (p *InstanceTypePublisher) Drop(ref v1.NodeClassReference) error {
	p.instanceTypes.publish(ref, cloudprovider.InstanceTypeSet{})
	e, ok := p.nodeClasses.Get(ref)
	if !ok || e.Intent.Published.Value == 0 {
		return nil
	}
	e.Intent.Published = state.Intended[int64]{}
	return client.IgnoreNotFound(p.update(ref, &e))
}

func (p *InstanceTypePublisher) update(ref v1.NodeClassReference, e *NodeClassEntry) error {
	k := p.nodeClasses.kind(ref)
	if k == nil {
		return nil
	}
	return k.published.Update(ref.Name, e)
}

// publish makes set the NodeClass's instance types and offerings, entry by entry, as an informer's relist does: it
// feeds each instance type and offering the set adds or changes, then drops each the set no longer has, offerings
// before their instance types, by feeding the zero entry. Each entry carries the set's generation. An entry equal to
// the one the store holds, by what the provider reports, is left as it is: it changes nothing and notifies no one, and
// keeps what the stored instance type caches about itself; an instance type equal to the stored one at the same
// generation has equal offerings, which it doesn't visit. There's no atomicity across entries: a reader meanwhile sees
// each entry at the old set or the new.
func (i *InstanceTypes) publish(ref v1.NodeClassReference, set cloudprovider.InstanceTypeSet) {
	gen := set.ObservedGeneration
	names := make(map[string]struct{}, len(set.Items))
	// changed are the instance types whose offerings the set may change, with their offerings' keys.
	changed := map[InstanceTypeKey]map[OfferingKey]struct{}{}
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
		i.store.Feed(key, next)
		offerings := make(map[OfferingKey]struct{}, len(it.Offerings))
		changed[key] = offerings
		for _, o := range it.Offerings {
			okey := OfferingKeyOf(key, o)
			offerings[okey] = struct{}{}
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
	for key := range i.byNodeClass.List(ref, client.UnsafeDisableDeepCopy) {
		_, kept := names[key.Name]
		offerings, ok := changed[key]
		if kept && !ok {
			continue
		}
		for okey := range i.offeringsOf.List(key, client.UnsafeDisableDeepCopy) {
			if _, ok := offerings[okey]; !ok {
				i.offerings.Feed(okey, Offering{})
			}
		}
		if !kept {
			i.store.Feed(key, InstanceType{})
		}
	}
}
