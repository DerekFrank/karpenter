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
	"slices"
	"sync"
	"sync/atomic"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// offeringsOf is the offerings of the provider's instance types, by OfferingKey, as a state.Source of the offering
// store, its one subscriber: an offering is of the instance type of its key that the adapter serves, which follows the
// provider's source. Each instance type the provider's source notifies is served anew, and the adapter notifies each
// offering it has and each offering of the one it replaced that it no longer has, which then drops. The store holds
// only what Get served, so the replaced instance type's offerings are every offering of it the store can hold, and no
// index of the store's is read.
type offeringsOf struct {
	instanceTypes state.Source[cloudprovider.OfferingKey, *cloudprovider.InstanceType]
	// mu orders the moves of served: each reads the provider's source under it, so the last move is of the newest
	// instance type, and it pairs the instance type a move replaces with the one it serves.
	mu sync.Mutex
	// served is the description of the instance type served under each key, of Key to *described: what Get reads,
	// without a lock, and moved only under mu, by a notification of the key or, for a key not yet served, by Keys.
	served sync.Map
	// described caches, per instance type, what reads of it need many times, which a requirements' String builds anew
	// each call: its offerings' keys, and its shape. An instance type is immutable, so an entry is current while it's of
	// the instance type the provider's source holds, by identity.
	described  sync.Map // of Key to *described
	subscribed atomic.Bool
}

// described is what offeringsOf caches of one instance type.
type described struct {
	it *cloudprovider.InstanceType
	// offerings are the instance type's offerings' requirements' strings, in order: their OfferingKey.Offering.
	offerings []string
	shape     instanceTypeShape
}

// offering returns the index of the offering whose requirements' string is offering, and whether d has one.
func (d *described) offering(offering string) (int, bool) {
	for i, o := range d.offerings {
		if o == offering {
			return i, true
		}
	}
	return 0, false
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

// serveLocked serves the instance type the provider's source holds under key, or none, and returns the description
// of the one it served before, nil for none, and of the one it serves now, nil for none.
func (o *offeringsOf) serveLocked(key Key) (prev, next *described) {
	if d, ok := o.served.Load(key); ok {
		prev = d.(*described)
	}
	if it, ok := o.instanceTypes.Get(key); ok {
		next = o.describe(key, it)
		o.served.Store(key, next)
	} else {
		o.described.Delete(key)
		o.served.Delete(key)
	}
	return prev, next
}

// Get returns the offering key names, of the instance type served under its key.
func (o *offeringsOf) Get(key OfferingKey) (Offering, bool) {
	d, ok := o.served.Load(key.InstanceTypeKey())
	if !ok {
		return Offering{}, false
	}
	if i, ok := d.(*described).offering(key.Offering); ok {
		return Offering{Offering: d.(*described).it.Offerings[i]}, true
	}
	return Offering{}, false
}

// Keys returns the key of every offering of every instance type the provider's source holds, serving each one not yet
// served: one served already is as the last notification of it left it, until the notification of its change moves it.
func (o *offeringsOf) Keys() []OfferingKey {
	o.mu.Lock()
	defer o.mu.Unlock()
	var keys []OfferingKey
	for _, k := range o.instanceTypes.Keys() {
		var d *described
		if served, ok := o.served.Load(k); ok {
			d = served.(*described)
		} else if _, d = o.serveLocked(k); d == nil {
			continue
		}
		for _, offering := range d.offerings {
			keys = append(keys, OfferingKey{NodeClass: k.NodeClass, InstanceType: k.InstanceType, Offering: offering})
		}
	}
	return keys
}

// Subscribe calls fn, for each instance type the provider's source notifies, once it serves it, with the key of each
// offering it has, then of each the instance type it replaced has that it doesn't. It panics if called twice: the
// served instance types pair each with the one it replaced for one subscriber.
func (o *offeringsOf) Subscribe(fn func(OfferingKey)) func() {
	if o.subscribed.Swap(true) {
		panic("offeringsOf subscribed twice: its one subscriber is the offering store")
	}
	return o.instanceTypes.Subscribe(func(k cloudprovider.OfferingKey) {
		o.mu.Lock()
		prev, next := o.serveLocked(k)
		o.mu.Unlock()
		if next != nil {
			for _, offering := range next.offerings {
				fn(OfferingKey{NodeClass: k.NodeClass, InstanceType: k.InstanceType, Offering: offering})
			}
		}
		if prev == nil || prev == next {
			return
		}
		for i, offering := range prev.offerings {
			// A repriced instance type has the offerings it replaced, mostly in the same order.
			if next != nil && (i < len(next.offerings) && next.offerings[i] == offering || slices.Contains(next.offerings, offering)) {
				continue
			}
			fn(OfferingKey{NodeClass: k.NodeClass, InstanceType: k.InstanceType, Offering: offering})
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
