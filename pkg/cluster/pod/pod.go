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

// Package pod holds the pod store, its indexes, and the PodScheduling handle of what the provisioner decides about each
// pod. See pkg/state/AGENTS.md.
package pod

import (
	"context"
	"time"

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// Entry is a pod's entry.
type Entry = state.Entry[*corev1.Pod, struct{}, Intent]

// Intent is what Karpenter decided about a pod. It drops with the pod.
type Intent struct {
	// Scheduling is what the provisioner decided about the pod as it scheduled it, through the Scheduling handle.
	Scheduling state.Intended[SchedulingFields]
}

// SchedulingFields are what Karpenter decides about a pod as it schedules it. Each time is set once, the first time.
type SchedulingFields struct {
	// AckedAt is when the provisioner first saw the pod as pending.
	AckedAt time.Time
	// DecidedAt is when the provisioner first decided whether the pod could schedule.
	DecidedAt time.Time
	// SchedulableAt is when a scheduling simulation first fit the pod to a node, until one fails it.
	SchedulableAt time.Time
	// NodeClaim is the NodeClaim the most recent scheduling simulation placed the pod on.
	NodeClaim string
}

// Index is an Index of the pods by values of type V, such as State.PodsByNode.
type Index[V comparable] = state.Index[types.NamespacedName, *corev1.Pod, struct{}, Intent, V]

// Progress is what the pod metrics have seen of a pod that was pending: whether it's still to start and to bind.
type Progress struct {
	Starting bool
	Binding  bool
}

// Progresses are the pods seen pending since this process started, with the Progress of each, which the pod
// metrics feed from their subscriber to the pod store and alone read. It's a stand-in until the pod store delivers to
// its subscribers in order: then the pod metrics observe each change's edges, counting only pods created after the pod
// store synced, with no state of their own, and this goes.
type Progresses struct {
	state.Reader[types.NamespacedName, Progress, struct{}, struct{}]
	store *state.Store[types.NamespacedName, Progress, struct{}, struct{}]
}

// NewProgress builds the pod metrics' Progresses. It builds a store, so a controller calls it from its Register.
func (p *Store) NewProgress() *Progresses {
	s := state.NewStore[types.NamespacedName, Progress, struct{}, struct{}]()
	return &Progresses{Reader: s.Reader, store: s}
}

// Feed records a pod's progress. The zero Progress drops it.
func (p *Progresses) Feed(key types.NamespacedName, progress Progress) {
	p.store.Feed(key, progress)
}

// Store is the pods, by namespaced name: an object store, with the intent the provisioner keeps about each.
type Store struct {
	state.Reader[types.NamespacedName, *corev1.Pod, struct{}, Intent]
	store *state.Store[types.NamespacedName, *corev1.Pod, struct{}, Intent]
	// byNode, byDaemonSet and bySimulatedNodeClaim are State.PodsByNode, PodsByDaemonSet and PodsBySimulatedNodeClaim.
	byNode               *Index[string]
	byDaemonSet          *Index[types.NamespacedName]
	bySimulatedNodeClaim *Index[string]
}

// New returns the pod store, which follows from, the newest version of each pod.
func New(clk clock.Clock, from state.Newest) *Store {
	store := state.NewObjectStore[types.NamespacedName, *corev1.Pod, struct{}, Intent](from, state.WithClock(clk))
	return &Store{
		Reader: store.Reader,
		store:  store,
		byNode: state.NewIndex(store, func(_ types.NamespacedName, e Entry) []string {
			return lo.Ternary(e.Object.Spec.NodeName != "", []string{e.Object.Spec.NodeName}, nil)
		}),
		byDaemonSet: state.NewIndex(store, func(_ types.NamespacedName, e Entry) []types.NamespacedName {
			if owner := metav1.GetControllerOf(e.Object); owner != nil && owner.Kind == "DaemonSet" {
				return []types.NamespacedName{{Namespace: e.Object.Namespace, Name: owner.Name}}
			}
			return nil
		}),
		bySimulatedNodeClaim: state.NewIndex(store, func(_ types.NamespacedName, e Entry) []string {
			nodeClaim := e.Intent.Scheduling.Value.NodeClaim
			return lo.Ternary(nodeClaim != "", []string{nodeClaim}, nil)
		}),
	}
}

// ByNode indexes the pods by spec.nodeName.
func (p *Store) ByNode() *Index[string] { return p.byNode }

// ByDaemonSet indexes the pods by the DaemonSet that controls them, whose newest pod DaemonSetPod samples.
func (p *Store) ByDaemonSet() *Index[types.NamespacedName] { return p.byDaemonSet }

// BySimulatedNodeClaim indexes the pods by the NodeClaim the provisioner's most recent scheduling simulation of each
// placed them on.
func (p *Store) BySimulatedNodeClaim() *Index[string] { return p.bySimulatedNodeClaim }

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (p *Store) Start(ctx context.Context) error { return p.store.Start(ctx) }

// Close stops the store.
func (p *Store) Close() { p.store.Close() }

// DaemonSetPod returns a copy of the DaemonSet's newest pod, a sample of its current template, or nil if cluster
// state holds none, read from PodsByDaemonSet. A pod samples its DaemonSet until it's gone, or until the garbage
// collector orphans it from a DaemonSet deleted without its pods.
func DaemonSetPod(podsByDaemonSet *Index[types.NamespacedName], daemonSet *appsv1.DaemonSet) *corev1.Pod {
	var newest *corev1.Pod
	for _, e := range podsByDaemonSet.List(client.ObjectKeyFromObject(daemonSet), client.UnsafeDisableDeepCopy) {
		if newest == nil || e.Object.CreationTimestamp.After(newest.CreationTimestamp.Time) ||
			(e.Object.CreationTimestamp.Equal(&newest.CreationTimestamp) && e.Object.Name > newest.Name) {
			newest = e.Object
		}
	}
	if newest == nil {
		return nil
	}
	return newest.DeepCopy()
}

// BoundTo returns copies of the pods bound to the Node named nodeName, read from PodsByNode, or none for "", a node in
// flight.
func BoundTo(podsByNode *Index[string], nodeName string) []*corev1.Pod {
	if nodeName == "" {
		return nil
	}
	var pods []*corev1.Pod
	for _, e := range podsByNode.List(nodeName) {
		pods = append(pods, e.Object)
	}
	return pods
}
