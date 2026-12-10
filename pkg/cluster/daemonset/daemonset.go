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
// schedule to, each DaemonSet's Latest pod, and the Subset of each one's Template. See pkg/cluster/AGENTS.md.
package daemonset

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	"sigs.k8s.io/karpenter/pkg/cluster/pod"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are a DaemonSet's derived fields.
//
// +state:derived:store=DaemonSet,key=types.NamespacedName,object=*appsv1.DaemonSet
type Derived struct {
	// Latest is the DaemonSet's newest pod, contributed by the pod store keyed by each pod's controlling DaemonSet.
	Latest Latest
}

// PodEntry is a pod's entry in the pod store, which the Latest DerivedField reads.
type PodEntry = pod.Entry

// Pods is the pod store's Reader, which the Latest DerivedField follows.
type Pods = pod.Reader

// TemplateSubset is the Subset of each DaemonSet's Template.
type TemplateSubset = state.Subset[types.NamespacedName, *appsv1.DaemonSet, Derived, Template]

// New returns the DaemonSet store, which follows from, the newest version of each DaemonSet, with each one's Latest
// pod from pods, keyed by each pod's controlling DaemonSet.
//
// The store is the DaemonSets, by namespaced name: an object store, with each one's Latest pod.
func New(from *overlay.Source, pods Pods) *Store {
	latest := state.DerivedFieldOf[types.NamespacedName, *appsv1.DaemonSet](state.ObjectSubset(pods), ownerOf, latestOf,
		Fields.Latest)
	return state.NewObjectStore[types.NamespacedName, *appsv1.DaemonSet, Derived](from, state.WithDerived(latest))
}

// ownerOf is the DaemonSet that controls a pod, or none.
func ownerOf(_ types.NamespacedName, o state.Object[*corev1.Pod]) types.NamespacedName {
	if owner := metav1.GetControllerOfNoCopy(o.Object); owner != nil && owner.Kind == "DaemonSet" {
		return types.NamespacedName{Namespace: o.Object.Namespace, Name: owner.Name}
	}
	return types.NamespacedName{}
}

// Templates is each DaemonSet's Template, which a Node's daemon overhead reads from the DaemonSet's side: each
// DaemonSet's selector resolves the Nodes it schedules to. Its In is its Subset of a DaemonSet store.
var Templates = state.SubsetSpec[types.NamespacedName, *appsv1.DaemonSet, Derived, Template]{Of: templateOf}

// Pod returns a copy of the DaemonSet's newest pod, a sample of its current template, or nil if pods holds none: its
// Latest pod, read by key, while pods still holds it controlled by the DaemonSet, which is the newest it holds, so that
// a scheduling pass reads each DaemonSet in O(1) whatever its pods; and only once that pod is gone or orphaned, until a
// newer pod replaces it, the newest of the DaemonSet's pods left (pod.DaemonSetPod).
func Pod(pods Pods, e Entry) *corev1.Pod {
	key := types.NamespacedName{Namespace: e.Object.Namespace, Name: e.Object.Name}
	if latest := e.Derived.Latest.Pod; latest != (types.NamespacedName{}) {
		if p, ok := pods.Get(latest, client.UnsafeDisableDeepCopy); ok && ownerOf(latest, state.Object[*corev1.Pod]{Object: p.Object}) == key {
			return p.Object.DeepCopy()
		}
	}
	return pod.DaemonSetPod(pods, e.Object)
}
