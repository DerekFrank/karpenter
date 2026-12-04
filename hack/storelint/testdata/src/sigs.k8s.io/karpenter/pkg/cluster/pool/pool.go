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

// Package pool is a stand-in for a pkg/cluster subpackage: it holds one kind's store, which it builds, and its
// builders carry the builds fact as pkg/cluster's do.
package pool

import (
	"context"

	"sigs.k8s.io/karpenter/pkg/state"
)

// Fields are the kind's Derived fields: each collection says what bounds it.
type Fields struct {
	Names map[string]int // bounded: names per pool
	Pods  []string       // want `Fields.Pods is a collection in a store's fields`
}

// Store is the kind's store, which pkg/cluster wires and State.Register adds to the manager.
type Store struct {
	state.Reader[string, string, Fields, struct{}]
	store *state.Store[string, string, Fields, struct{}]
	Raw   *state.Store[string, string, int, struct{}] // want `Store.Raw exports a raw store`
}

// New builds the kind's store, so it carries the builds fact.
func New() *Store { // want New:"builds"
	store := state.NewStore[string, string, Fields, struct{}]()
	return &Store{Reader: store.Reader, store: store}
}

// DeriveHealth is a builder a controller calls from its Register with its policy.
func (s *Store) DeriveHealth(unhealthy func(string) bool) { // want DeriveHealth:"builds"
	state.Derive(s.Reader, s.store, unhealthy)
}

// Start runs the store, which State.Register adds to the manager as a runnable.
func (s *Store) Start(ctx context.Context) error { return s.store.Start(ctx) }

// Inner returns the raw store.
func (s *Store) Inner() *state.Store[string, string, Fields, struct{}] { return s.store } // want `Inner returns a raw store`

// Healthy reads the store, and builds nothing.
func (s *Store) Healthy() bool {
	_, ok := s.Get("a")
	return ok
}
