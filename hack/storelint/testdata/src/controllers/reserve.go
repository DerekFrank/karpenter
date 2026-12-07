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

package controllers

import (
	"errors"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// reserver reserves nodes, and binds, releases, returns, stores or passes on what it reserved on every path, or doesn't.
type reserver struct {
	pools *cluster.Pools
	held  cluster.Reservations
	last  cluster.Reservation
	queue []cluster.Reservation
}

// released releases the claims on the path that drops them, and stores them on the other.
func (r *reserver) released(fail bool) error {
	reservations := r.pools.ReserveNodes("a", 3, 2)
	if fail {
		reservations.Release()
		return errors.New("failed")
	}
	r.held = reservations
	return nil
}

// leaked returns early without releasing what it reserved.
func (r *reserver) leaked(fail bool) error {
	reservations := r.pools.ReserveNodes("a", 3, 2) // want `the claims ReserveNodes returns are dropped on a path to the return at line 49: release or bind them, return them, store them or pass them on, on every path`
	if fail {
		return errors.New("failed")
	}
	return use(reservations)
}

// discarded never looks at what it reserved.
func (r *reserver) discarded() {
	r.pools.ReserveNodes("a", 3, 2) // want `the claims ReserveNodes returns are dropped on a path to the end of the function`
}

// guarded returns early only when it reserved nothing, and binds each claim otherwise.
func (r *reserver) guarded() {
	reservations := r.pools.ReserveNodes("a", 3, 1)
	if len(reservations) == 0 {
		return
	}
	for _, c := range reservations {
		c.Bind("a")
	}
}

// counted returns early when it counted none, and stores each claim otherwise.
func (r *reserver) counted(names []string) { // want counted:"reserveCount"
	reservations := r.pools.ReserveNodes("a", 3, len(names))
	n := len(reservations)
	if n <= 0 {
		return
	}
	for i := range names[:n] {
		r.queue = append(r.queue, reservations[i])
	}
}

// nilGuard returns early only when the claim is nil.
func (r *reserver) nilGuard() {
	c := r.pools.ReserveOne("a")
	if c == nil {
		return
	}
	r.last = c
}

// looped skips a pool over its replicas without releasing what it reserved for it.
func (r *reserver) looped(names []string) {
	for _, name := range names {
		reservations, over := r.pools.ReserveSome(name, 1) // want `the claims ReserveSome returns are dropped on a path back to the call, in a loop`
		if over {
			continue
		}
		r.held = append(r.held, reservations...)
	}
}

// loopedReleased releases what it reserved for a pool it skips.
func (r *reserver) loopedReleased(names []string) {
	for _, name := range names {
		reservations, over := r.pools.ReserveSome(name, 1)
		if over {
			reservations.Release()
			continue
		}
		r.held = append(r.held, reservations...)
	}
}

// returned returns what it reserved; deferred releases it as it returns.
func (r *reserver) returned() cluster.Reservations { return r.pools.ReserveNodes("a", 1, 1) }

func (r *reserver) deferred(fail bool) error {
	reservations := r.pools.ReserveNodes("a", 1, 1)
	defer reservations.Release()
	if fail {
		return errors.New("failed")
	}
	return nil
}

// panics drops nothing on the path that panics.
func (r *reserver) panics(fail bool) {
	reservations := r.pools.ReserveNodes("a", 1, 1)
	if fail {
		panic("failed")
	}
	r.held = reservations
}

// shortfall reserves what a store read says the pool lacks, which is stale by the time Reserve admits.
func (r *reserver) shortfall(want int) { // want shortfall:"reserveCount"
	e, _ := r.pools.Get("a")
	r.held = r.pools.ReserveNodes("a", 3, want-e.Derived) // want `the n of ReserveNodes is computed from a store read \(the Get at line 137\): pass the most the caller wants, and let admit check what the store holds under its lock`
	for _, e := range r.pools.List(client.UnsafeDisableDeepCopy) {
		r.held, _ = r.pools.ReserveSome("a", e.Derived) // want `the n of ReserveSome is computed from a store read \(the List at line 139\)`
	}
	// A limit read from the store isn't n, and admit checks it again.
	r.held = r.pools.ReserveNodes("a", e.Derived, want)
}

func use(cluster.Reservations) error { return nil }
