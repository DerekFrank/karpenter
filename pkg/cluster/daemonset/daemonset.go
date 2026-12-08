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
// schedule to, each DaemonSet's Latest pod, and the store of every DaemonSet's Template. See pkg/state/AGENTS.md.
package daemonset

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/state"
)

// Derived are a DaemonSet's derived fields.
type Derived struct {
	// Latest is the DaemonSet's newest pod, contributed by the pod store keyed by each pod's controlling DaemonSet.
	Latest Latest
}

// Entry is a DaemonSet's entry.
type Entry = state.Entry[*appsv1.DaemonSet, Derived, struct{}]

// PodEntry is a pod's entry in the pod store, which the Latest Derive reads.
type PodEntry = state.Entry[*corev1.Pod, struct{}, struct{}]

// Pods is the pod store's Reader, which the Latest Derive follows.
type Pods = state.Reader[types.NamespacedName, *corev1.Pod, struct{}, struct{}]

// TemplateTile is the Tile of each DaemonSet's Template.
type TemplateTile = state.Tile[types.NamespacedName, *appsv1.DaemonSet, Derived, struct{}, Template]

// AllEntry is the entry of every DaemonSet's Template, under AllKey.
type AllEntry = state.Entry[struct{}, AllDerived, struct{}]

// Store is the DaemonSets, by namespaced name: an object store, with each one's Latest pod, and the store of every
// DaemonSet's Template, under one key.
type Store struct {
	state.Reader[types.NamespacedName, *appsv1.DaemonSet, Derived, struct{}]
	store *state.Store[types.NamespacedName, *appsv1.DaemonSet, Derived, struct{}]
	// templates is the Tile of each DaemonSet's Template.
	templates *TemplateTile
	// all is every DaemonSet's Template, under AllKey.
	all *state.Store[string, struct{}, AllDerived, struct{}]
	// allTile is the Tile of all's entry.
	allTile *state.Tile[string, struct{}, AllDerived, struct{}, AllTile]
}

// New returns the DaemonSet store, which follows from, the newest version of each DaemonSet, and the store of every
// DaemonSet's Template, which a DeriveFrom of the Templates keeps.
func New(from state.Newest) *Store {
	store := state.NewObjectStore[types.NamespacedName, *appsv1.DaemonSet, Derived, struct{}](from)
	all := state.NewStore[string, struct{}, AllDerived, struct{}]()
	d := &Store{
		Reader:    store.Reader,
		store:     store,
		templates: state.TileOf(store.Reader, templateOf),
		all:       all,
		allTile:   state.TileOf(all.Reader, func(_ string, e AllEntry) AllTile { return AllTile{Templates: e.Derived.Templates} }),
	}
	state.DeriveFrom(d.templates, all,
		func(types.NamespacedName, Template) string { return AllKey },
		func(k types.NamespacedName, m state.Mosaic[types.NamespacedName, Template]) templateEntry {
			return templateEntry{key: k, template: m.Source(), ok: true}
		},
		func(f *AllDerived) **Templates { return &f.Templates })
	return d
}

// DeriveLatest derives each DaemonSet's Latest pod from pods, keyed by each pod's controlling DaemonSet.
func (d *Store) DeriveLatest(pods Pods) {
	state.Derive(pods, d.store, ownerOf, latestOf, func(f *Derived) *Latest { return &f.Latest }, state.FromObject())
}

// ownerOf is the DaemonSet that controls a pod, or none.
func ownerOf(_ types.NamespacedName, e PodEntry) types.NamespacedName {
	if owner := metav1.GetControllerOf(e.Object); owner != nil && owner.Kind == "DaemonSet" {
		return types.NamespacedName{Namespace: e.Object.Namespace, Name: owner.Name}
	}
	return types.NamespacedName{}
}

// Templates is the Tile of each DaemonSet's Template.
func (d *Store) Templates() *TemplateTile { return d.templates }

// All is the Tile of every DaemonSet's Template, under AllKey. A reader of every DaemonSet, such as a Node's daemon
// overhead, reads it through a With of AllKey alone: a With's keys come from its source's tile, which can't name a
// DaemonSet before it exists, so a With of the DaemonSets' own keys would never see one added.
func (d *Store) All() *state.Tile[string, struct{}, AllDerived, struct{}, AllTile] { return d.allTile }

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (d *Store) Start(ctx context.Context) error { return d.store.Start(ctx) }

// Close stops the store, and the store of every Template.
func (d *Store) Close() {
	d.store.Close()
	d.all.Close()
}
