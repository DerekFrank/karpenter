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

// Package daemonset holds the DaemonSet store, whose DaemonSets the scheduler counts as overhead on every node they
// schedule to. See pkg/state/AGENTS.md.
package daemonset

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/state"
)

// Entry is a DaemonSet's entry.
type Entry = state.Entry[*appsv1.DaemonSet, struct{}, struct{}]

// Store is the DaemonSets, by namespaced name: an object store.
type Store struct {
	state.Reader[types.NamespacedName, *appsv1.DaemonSet, struct{}, struct{}]
	store *state.Store[types.NamespacedName, *appsv1.DaemonSet, struct{}, struct{}]
}

// New returns the DaemonSet store, which follows from, the newest version of each DaemonSet.
func New(from state.Newest) *Store {
	store := state.NewObjectStore[types.NamespacedName, *appsv1.DaemonSet, struct{}, struct{}](from)
	return &Store{Reader: store.Reader, store: store}
}

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (d *Store) Start(ctx context.Context) error { return d.store.Start(ctx) }

// Close stops the store.
func (d *Store) Close() { d.store.Close() }
