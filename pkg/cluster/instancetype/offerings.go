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
	"hash/fnv"
	"sync"

	"github.com/awslabs/operatorpkg/state"
	"github.com/samber/lo"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// offeringsOf is the offerings of the provider's instance types, by OfferingKey, as a state.Source of the offering
// store: an offering is its instance type's, read from the provider's source, so that a change of an instance type
// notifies each offering it has, and each the offering store holds of it that it no longer has, which then drops.
type offeringsOf struct {
	instanceTypes state.Source[cloudprovider.OfferingKey, *cloudprovider.InstanceType]
	// held is the offering store, which holds the offerings of an instance type that it notifies again once the
	// instance type changes, set once the store is built.
	held OfferingReader
	// described caches, per instance type, what reads of it need many times, which a requirements' String builds anew
	// each call: its offerings' keys, and its shape. An instance type is immutable, so an entry is current while it's of
	// the instance type the provider's source holds, by identity.
	described sync.Map // of Key to *described
}

// described is what offeringsOf caches of one instance type.
type described struct {
	it *cloudprovider.InstanceType
	// offerings are the instance type's offerings' requirements' strings, in order: their OfferingKey.Offering.
	offerings []string
	shape     instanceTypeShape
}

// describe returns the cache entry of it, the instance type under key, building it once per instance type the
// provider's source holds: one it no longer holds, such as the one a change replaced, is described but not cached, so
// the cache holds only current instance types.
func (o *offeringsOf) describe(key Key, it *cloudprovider.InstanceType) *described {
	if d, ok := o.described.Load(key); ok && d.(*described).it == it {
		return d.(*described)
	}
	d := &described{it: it, offerings: make([]string, len(it.Offerings))}
	h := fnv.New64a()
	write := func(str string) {
		_, _ = h.Write([]byte(str))
		_, _ = h.Write([]byte{0})
	}
	write(it.Name)
	write(it.Requirements.String())
	for i, off := range it.Offerings {
		d.offerings[i] = off.Requirements.String()
		write(d.offerings[i])
	}
	d.shape = instanceTypeShape{Fingerprint: int64(h.Sum64())} //nolint:gosec // a hash, wrapping
	if current, ok := o.instanceTypes.Get(key); ok && current == it {
		o.described.Store(key, d)
	}
	return d
}

// Get returns the offering key names, of the instance type the provider's source holds now.
func (o *offeringsOf) Get(key OfferingKey) (Offering, bool) {
	k := key.InstanceTypeKey()
	it, ok := o.instanceTypes.Get(k)
	if !ok {
		return Offering{}, false
	}
	for i, offering := range o.describe(k, it).offerings {
		if offering == key.Offering {
			return Offering{Offering: it.Offerings[i]}, true
		}
	}
	return Offering{}, false
}

// Keys returns the key of every offering of every instance type the provider's source holds.
func (o *offeringsOf) Keys() []OfferingKey {
	var keys []OfferingKey
	for _, k := range o.instanceTypes.Keys() {
		if it, ok := o.instanceTypes.Get(k); ok {
			for _, offering := range o.describe(k, it).offerings {
				keys = append(keys, OfferingKey{NodeClass: k.NodeClass, InstanceType: k.InstanceType, Offering: offering})
			}
		}
	}
	return keys
}

// Subscribe calls fn, for each instance type the provider's source notifies, with the key of each offering it has,
// then of each the offering store holds of it that it no longer has.
func (o *offeringsOf) Subscribe(fn func(OfferingKey)) func() {
	return o.instanceTypes.Subscribe(func(k cloudprovider.OfferingKey) {
		var has map[OfferingKey]struct{}
		if it, ok := o.instanceTypes.Get(k); ok {
			offerings := o.describe(k, it).offerings
			has = make(map[OfferingKey]struct{}, len(offerings))
			for _, offering := range offerings {
				okey := OfferingKey{NodeClass: k.NodeClass, InstanceType: k.InstanceType, Offering: offering}
				has[okey] = struct{}{}
				fn(okey)
			}
		} else {
			o.described.Delete(k)
		}
		for okey := range byInstanceType.List(o.held, k) {
			if !lo.HasKey(has, okey) {
				fn(okey)
			}
		}
	})
}

// HasSynced returns whether the provider's source has synced.
func (o *offeringsOf) HasSynced() bool { return o.instanceTypes.HasSynced() }

// instanceTypeShape is what matching a NodeOverlay reads of an instance type, the subset of its entry that its
// NodeClass's StatusDerived.Shape is derived from: the fingerprint of its name, requirements and offerings'
// requirements, so that a change of anything else, such as a price, is the same subset and recomputes nothing.
//
// +state:equal
type instanceTypeShape struct {
	Fingerprint int64
}

// shapeOf returns the shape of an instance type's entry, the zero shape for an entry without one: the fingerprint of
// its name, requirements and offerings' requirements, in order, which its NodeClass's shape sums, wrapping, so it's
// signed, as state.Sum's are.
func (o *offeringsOf) shapeOf(k Key, e Entry) instanceTypeShape {
	if e.Object == nil {
		return instanceTypeShape{}
	}
	return o.describe(k, e.Object).shape
}
