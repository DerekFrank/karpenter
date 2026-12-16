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

// Package offering holds Source, an OfferingSource for a provider whose instance types are a function of the NodeClass
// and of the provider's own state, such as KWOK's and the fake's.
package offering

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// Resolve returns a NodeClass's instance types, every one even with no offering available, from the NodeClass it's
// passed and the provider's own state, never reading the NodeClass back through a client, and the generation of the
// NodeClass they reflect (NodeClassStatus.ObservedGeneration): the NodeClass's own, or an earlier one while the
// provider's state lags its spec. An error, or a panic, fails the resolution, and the source keeps the instance types
// it held. What it returns is the source's from then on: the provider never changes it, and returns new instance types
// instead.
type Resolve func(ctx context.Context, nodeClass client.Object) (instanceTypes cloudprovider.InstanceTypes, observedGeneration int64, err error)

// Source is the OfferingSource of a provider that resolves each NodeClass's instance types whole (Resolve): on each
// Observe, and on each Refresh, which the provider calls once a change of its own state changes what Resolve returns,
// such as an offering it found without capacity on a Create, before the Create returns. Each resolution of a NodeClass
// replaces its entries, notifying each one that changed, by identity, then its status. Resolutions of one NodeClass
// run one at a time, in the order they're called.
type Source struct {
	resolve Resolve
	// locks are each NodeClass's resolution lock, a *sync.Mutex, by reference.
	locks sync.Map

	mu       sync.RWMutex
	entries  map[cloudprovider.OfferingKey]*cloudprovider.InstanceType
	names    map[v1.NodeClassReference]map[string]struct{}
	statuses map[v1.NodeClassReference]cloudprovider.NodeClassStatus
	// observed is the NodeClass each Observe last handed the source, which Refresh resolves again.
	observed map[v1.NodeClassReference]client.Object

	instanceTypeSubs subscribers[cloudprovider.OfferingKey]
	statusSubs       subscribers[v1.NodeClassReference]
}

var _ cloudprovider.OfferingSource = (*Source)(nil)

// NewSource returns the source of the instance types resolve returns.
func NewSource(resolve Resolve) *Source {
	return &Source{
		resolve:  resolve,
		entries:  map[cloudprovider.OfferingKey]*cloudprovider.InstanceType{},
		names:    map[v1.NodeClassReference]map[string]struct{}{},
		statuses: map[v1.NodeClassReference]cloudprovider.NodeClassStatus{},
		observed: map[v1.NodeClassReference]client.Object{},
	}
}

// Observe resolves the NodeClass's instance types from nodeClass, and returns the resolution's error, or drops its
// entries and status for a nil nodeClass. A NodeClass recreated under its name, by UID, drops its predecessor's entries
// before it resolves.
func (s *Source) Observe(ctx context.Context, ref v1.NodeClassReference, nodeClass client.Object) error {
	lock := s.lockOf(ref)
	lock.Lock()
	defer lock.Unlock()
	s.mu.Lock()
	prev := s.observed[ref]
	if nodeClass == nil {
		delete(s.observed, ref)
	} else {
		s.observed[ref] = nodeClass
	}
	s.mu.Unlock()
	if nodeClass == nil || (prev != nil && prev.GetUID() != nodeClass.GetUID()) {
		s.replace(ref, nil)
		s.setStatus(ref, cloudprovider.NodeClassStatus{}, false)
	}
	if nodeClass == nil {
		return nil
	}
	return s.resolveLocked(ctx, ref, nodeClass)
}

// Refresh resolves the instance types of the NodeClass ref names again, from the NodeClass Observe last handed the
// source, and returns the resolution's error; it does nothing for a NodeClass the source hasn't observed. A provider
// calls it once its own state changes what Resolve returns for the NodeClass, and returns once the entries it changes
// are notified.
func (s *Source) Refresh(ctx context.Context, ref v1.NodeClassReference) error {
	lock := s.lockOf(ref)
	lock.Lock()
	defer lock.Unlock()
	s.mu.RLock()
	nodeClass := s.observed[ref]
	s.mu.RUnlock()
	if nodeClass == nil {
		return nil
	}
	return s.resolveLocked(ctx, ref, nodeClass)
}

// NodeClasses returns each NodeClass the source has observed and that isn't gone.
func (s *Source) NodeClasses() []v1.NodeClassReference {
	s.mu.RLock()
	defer s.mu.RUnlock()
	refs := make([]v1.NodeClassReference, 0, len(s.observed))
	for ref := range s.observed {
		refs = append(refs, ref)
	}
	return refs
}

// InstanceTypes returns the source's instance types.
func (s *Source) InstanceTypes() state.Source[cloudprovider.OfferingKey, *cloudprovider.InstanceType] {
	return instanceTypes{s}
}

// Statuses returns the outcome of the last resolution of each NodeClass since it was observed.
func (s *Source) Statuses() state.Source[v1.NodeClassReference, cloudprovider.NodeClassStatus] {
	return statuses{s}
}

// hasSynced returns whether every NodeClass the source observed has a status: a resolution of it finished.
func (s *Source) hasSynced() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for ref := range s.observed {
		if _, ok := s.statuses[ref]; !ok {
			return false
		}
	}
	return true
}

// instanceTypes is a Source's instance types, as a state.Source.
type instanceTypes struct{ s *Source }

func (i instanceTypes) Get(key cloudprovider.OfferingKey) (*cloudprovider.InstanceType, bool) {
	i.s.mu.RLock()
	defer i.s.mu.RUnlock()
	it, ok := i.s.entries[key]
	return it, ok
}

func (i instanceTypes) Keys() []cloudprovider.OfferingKey {
	i.s.mu.RLock()
	defer i.s.mu.RUnlock()
	keys := make([]cloudprovider.OfferingKey, 0, len(i.s.entries))
	for k := range i.s.entries {
		keys = append(keys, k)
	}
	return keys
}

func (i instanceTypes) Subscribe(fn func(cloudprovider.OfferingKey)) func() {
	return i.s.instanceTypeSubs.subscribe(fn)
}

func (i instanceTypes) HasSynced() bool { return i.s.hasSynced() }

// statuses is a Source's statuses, as a state.Source.
type statuses struct{ s *Source }

func (st statuses) Get(ref v1.NodeClassReference) (cloudprovider.NodeClassStatus, bool) {
	st.s.mu.RLock()
	defer st.s.mu.RUnlock()
	status, ok := st.s.statuses[ref]
	return status, ok
}

func (st statuses) Keys() []v1.NodeClassReference {
	st.s.mu.RLock()
	defer st.s.mu.RUnlock()
	keys := make([]v1.NodeClassReference, 0, len(st.s.statuses))
	for ref := range st.s.statuses {
		keys = append(keys, ref)
	}
	return keys
}

func (st statuses) Subscribe(fn func(v1.NodeClassReference)) func() {
	return st.s.statusSubs.subscribe(fn)
}

func (st statuses) HasSynced() bool { return st.s.hasSynced() }

func (s *Source) lockOf(ref v1.NodeClassReference) *sync.Mutex {
	lock, _ := s.locks.LoadOrStore(ref, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

// resolveLocked resolves nodeClass, under its NodeClass's resolution lock, and replaces its entries and then its status
// with the outcome: a failure replaces its status alone, keeping the generation its entries reflect.
func (s *Source) resolveLocked(ctx context.Context, ref v1.NodeClassReference, nodeClass client.Object) error {
	its, observed, err := s.safeResolve(ctx, nodeClass)
	status := cloudprovider.NodeClassStatus{UID: nodeClass.GetUID(), Generation: nodeClass.GetGeneration(), ObservedGeneration: observed, Err: err}
	if err == nil {
		s.replace(ref, its)
	} else {
		status.ObservedGeneration = 0
		if prev, ok := s.Statuses().Get(ref); ok && prev.UID == nodeClass.GetUID() {
			status.ObservedGeneration = prev.ObservedGeneration
		}
	}
	s.setStatus(ref, status, true)
	return err
}

// safeResolve returns what resolve returns for nodeClass, and a panic of the provider's as an error, so that a
// NodeClass whose provider panics is failed rather than never resolved.
func (s *Source) safeResolve(ctx context.Context, nodeClass client.Object) (its cloudprovider.InstanceTypes, observed int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.FromContext(ctx).Error(fmt.Errorf("%v", r), "cloud provider panicked resolving instance types", "stacktrace", string(debug.Stack()))
			its, observed, err = nil, 0, fmt.Errorf("cloud provider panicked, %v", r)
		}
	}()
	return s.resolve(ctx, nodeClass)
}

// replace makes its the NodeClass's entries, and notifies each key it adds, changes or drops.
func (s *Source) replace(ref v1.NodeClassReference, its cloudprovider.InstanceTypes) {
	var changed []cloudprovider.OfferingKey
	s.mu.Lock()
	names := make(map[string]struct{}, len(its))
	for _, it := range its {
		if it == nil {
			continue
		}
		names[it.Name] = struct{}{}
		key := cloudprovider.OfferingKey{NodeClass: ref, InstanceType: it.Name}
		if s.entries[key] != it {
			s.entries[key] = it
			changed = append(changed, key)
		}
	}
	for name := range s.names[ref] {
		if _, ok := names[name]; !ok {
			key := cloudprovider.OfferingKey{NodeClass: ref, InstanceType: name}
			delete(s.entries, key)
			changed = append(changed, key)
		}
	}
	if len(names) == 0 {
		delete(s.names, ref)
	} else {
		s.names[ref] = names
	}
	s.mu.Unlock()
	s.instanceTypeSubs.notify(changed...)
}

// setStatus sets the NodeClass's status, or drops it for !ok, and notifies its key if it changed.
func (s *Source) setStatus(ref v1.NodeClassReference, status cloudprovider.NodeClassStatus, ok bool) {
	s.mu.Lock()
	cur, had := s.statuses[ref]
	if had == ok && (!ok || cur.Equal(status)) {
		s.mu.Unlock()
		return
	}
	if ok {
		s.statuses[ref] = status
	} else {
		delete(s.statuses, ref)
	}
	s.mu.Unlock()
	s.statusSubs.notify(ref)
}

// subscribers are the funcs a Source's Subscribe adds, for keys of K.
type subscribers[K comparable] struct {
	mu  sync.Mutex
	fns map[*func(K)]struct{}
}

func (subs *subscribers[K]) subscribe(fn func(K)) func() {
	h := &fn
	subs.mu.Lock()
	defer subs.mu.Unlock()
	if subs.fns == nil {
		subs.fns = map[*func(K)]struct{}{}
	}
	subs.fns[h] = struct{}{}
	return func() {
		subs.mu.Lock()
		defer subs.mu.Unlock()
		delete(subs.fns, h)
	}
}

// notify calls every subscriber with each key, holding none of the source's locks.
func (subs *subscribers[K]) notify(keys ...K) {
	if len(keys) == 0 {
		return
	}
	subs.mu.Lock()
	fns := make([]func(K), 0, len(subs.fns))
	for fn := range subs.fns {
		fns = append(fns, *fn)
	}
	subs.mu.Unlock()
	for _, fn := range fns {
		for _, k := range keys {
			fn(k)
		}
	}
}
