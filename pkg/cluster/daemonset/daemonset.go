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
// schedule to, each DaemonSet's Latest pod, and the Tile of each one's Template. See pkg/state/AGENTS.md.
package daemonset

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// Derived are a DaemonSet's derived fields.
type Derived struct {
	// Latest is the DaemonSet's newest pod, contributed by the pod store keyed by each pod's controlling DaemonSet.
	Latest Latest
}

// Entry is a DaemonSet's entry.
type Entry = state.Entry[*appsv1.DaemonSet, Derived]

// PodEntry is a pod's entry in the pod store, which the Latest Derivation reads.
type PodEntry = pod.Entry

// Pods is the pod store's Reader, which the Latest Derivation follows.
type Pods = state.Reader[types.NamespacedName, *corev1.Pod, pod.Derived]

// TemplateTile is the Tile of each DaemonSet's Template.
type TemplateTile = state.Tile[types.NamespacedName, *appsv1.DaemonSet, Derived, Template]

// Store is the DaemonSets, by namespaced name: an object store, with each one's Latest pod, and the Tile of each one's
// Template.
type Store struct {
	state.Reader[types.NamespacedName, *appsv1.DaemonSet, Derived]
	store *state.Store[types.NamespacedName, *appsv1.DaemonSet, Derived]
	// templates is the Tile of each DaemonSet's Template.
	templates *TemplateTile
}

// New returns the DaemonSet store, which follows from, the newest version of each DaemonSet.
func New(from *overlay.Source) *Store {
	store := state.NewObjectStore[types.NamespacedName, *appsv1.DaemonSet, Derived](from)
	return &Store{Reader: store.Reader, store: store, templates: state.TileOf(store.Reader, templateOf)}
}

// DeriveLatest derives each DaemonSet's Latest pod from pods, keyed by each pod's controlling DaemonSet.
func (d *Store) DeriveLatest(pods Pods) {
	state.DeriveFrom(state.ObjectTile(pods), d.store, ownerOf, latestOf, func(f *Derived) *Latest { return &f.Latest })
}

// ownerOf is the DaemonSet that controls a pod, or none.
func ownerOf(_ types.NamespacedName, o state.Object[*corev1.Pod]) types.NamespacedName {
	if owner := metav1.GetControllerOf(o.Object); owner != nil && owner.Kind == "DaemonSet" {
		return types.NamespacedName{Namespace: o.Object.Namespace, Name: owner.Name}
	}
	return types.NamespacedName{}
}

// Templates is the Tile of each DaemonSet's Template, which a Node's daemon overhead reads from the DaemonSet's side:
// each DaemonSet's selector resolves the Nodes it schedules to.
func (d *Store) Templates() *TemplateTile { return d.templates }

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (d *Store) Start(ctx context.Context) error { return d.store.Start(ctx) }

// Close stops the store.
func (d *Store) Close() { d.store.Close() }
