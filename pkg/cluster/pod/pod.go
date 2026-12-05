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
	// byNode, byNamespacedNode, byDaemonSet and bySimulatedNodeClaim are State.PodsByNode, PodsByNamespacedNode,
	// PodsByDaemonSet and PodsBySimulatedNodeClaim.
	byNode               *Index[string]
	byNamespacedNode     *Index[NamespacedNode]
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
		byNamespacedNode: state.NewIndex(store, func(_ types.NamespacedName, e Entry) []NamespacedNode {
			if e.Object.Spec.NodeName == "" {
				return nil
			}
			return []NamespacedNode{{Namespace: e.Object.Namespace, Node: e.Object.Spec.NodeName}}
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

// NamespacedNode is a namespace on a Node: the pods of the namespace bound to the Node.
type NamespacedNode struct {
	Namespace string
	Node      string
}

// ByNamespacedNode indexes the pods bound to a Node by their namespace and spec.nodeName. A namespace's bound pods are
// those under it on each Node, so a reader of a namespace's pods reads it Node by Node, rather than the index holding
// every pod of a namespace under one value, whose keys each pod created or deleted in it would copy.
func (p *Store) ByNamespacedNode() *Index[NamespacedNode] { return p.byNamespacedNode }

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

// Scheduling is the handle of what the provisioner decides about each pod as it schedules it, the Scheduling
// intent on the pod's entry, for the provisioner, its one writer, and the provisioning pod controller, which acks the
// pods the provisioner will schedule. Each write reads the pod's entry, changes its fields and Updates them, again on
// a conflict, since its callers, inside a scheduling pass, can't requeue: a write whose retries run out is dropped, as
// the intent conflicts counter counts. A pod the store doesn't hold has no intent, so a write for it does nothing.
type Scheduling struct {
	clock  clock.Clock
	pods   *Store
	intent *state.Intent[types.NamespacedName, *corev1.Pod, struct{}, Intent, SchedulingFields]
}

// NewScheduling returns the Scheduling handle of the pods' intent.
func NewScheduling(clk clock.Clock, pods *Store) *Scheduling {
	return &Scheduling{
		clock: clk,
		pods:  pods,
		intent: intent.New(pods.store, intent.PodResource, metrics.PodIntentStore, metrics.SchedulingIntentField,
			func(i *Intent) *state.Intended[SchedulingFields] { return &i.Scheduling }),
	}
}

// write changes the pod's fields with change, and returns them as written, and whether it wrote them. A change that
// leaves them as they were writes nothing, and returns them.
func (p *Scheduling) write(pod types.NamespacedName, change func(*SchedulingFields)) (written SchedulingFields, ok bool) {
	// Most writes change nothing, such as an ack of a pod acked already, so a read without a copy of the pod rules them
	// out first.
	shared, exists := p.pods.Get(pod, client.UnsafeDisableDeepCopy)
	if !exists {
		return written, false
	}
	next := shared.Intent.Scheduling.Value
	if change(&next); next == shared.Intent.Scheduling.Value {
		return next, true
	}
	err := intent.RetryOnConflict(metrics.PodIntentStore, metrics.SchedulingIntentField, func() error {
		e, exists := p.pods.Get(pod)
		if !exists {
			return apierrors.NewNotFound(intent.PodResource, pod.String())
		}
		f := &e.Intent.Scheduling.Value
		before := *f
		if change(f); *f == before {
			written = before
			return nil
		}
		if err := p.intent.Update(pod, &e); err != nil {
			return err
		}
		written = e.Intent.Scheduling.Value
		return nil
	})
	return written, err == nil
}

// Ack records when the provisioner first saw each pod as pending.
func (p *Scheduling) Ack(pods ...*corev1.Pod) {
	now := p.clock.Now()
	for _, pod := range pods {
		p.write(client.ObjectKeyFromObject(pod), func(f *SchedulingFields) {
			f.AckedAt = lo.Ternary(f.AckedAt.IsZero(), now, f.AckedAt)
		})
	}
}

// MarkDecisions records when the provisioner first tried to schedule each pod, and when a simulation first fit each
// pod for the pod metrics, and maps each pod to the NodeClaim it was simulated against. It observes each pod's decision
// latency once.
func (p *Scheduling) MarkDecisions(podErrors map[*corev1.Pod]error, npPods map[string][]*corev1.Pod, ncPods map[string][]*corev1.Pod) {
	now := p.clock.Now()
	for pod := range podErrors {
		p.markDecision(client.ObjectKeyFromObject(pod), now, func(f *SchedulingFields) {
			f.SchedulableAt, f.NodeClaim = time.Time{}, ""
		})
	}
	for _, pods := range npPods {
		for _, pod := range pods {
			// Skip pods that are already bound to a node (e.g. pods from deleting nodes
			// included in the scheduling simulation for capacity planning). Storing a new
			// timestamp for already-bound pods would cause negative metric values since
			// their PodScheduled LastTransitionTime is in the past.
			if podutils.IsScheduled(pod) {
				continue
			}
			p.markDecision(client.ObjectKeyFromObject(pod), now, func(f *SchedulingFields) {
				f.SchedulableAt = lo.Ternary(f.SchedulableAt.IsZero(), now, f.SchedulableAt)
			})
		}
	}
	p.MapToNodeClaims(ncPods)
}

// markDecision applies the decision to the pod's fields, records now as when the pod was first decided on, and
// observes the decision latency from the pod's ack the first time.
func (p *Scheduling) markDecision(pod types.NamespacedName, now time.Time, decide func(*SchedulingFields)) {
	var first bool
	written, ok := p.write(pod, func(f *SchedulingFields) {
		decide(f)
		if first = f.DecidedAt.IsZero(); first {
			f.DecidedAt = now
		}
	})
	// We should have ACK'd the pod.
	if ok && first && !written.AckedAt.IsZero() {
		SchedulingDecisionSeconds.Observe(p.clock.Since(written.AckedAt).Seconds(), nil)
	}
}

// MapToNodeClaims maps each pod to the NodeClaim it was simulated against, by the NodeClaim's name.
func (p *Scheduling) MapToNodeClaims(ncPods map[string][]*corev1.Pod) {
	for nodeClaim, pods := range ncPods {
		for _, pod := range pods {
			p.write(client.ObjectKeyFromObject(pod), func(f *SchedulingFields) { f.NodeClaim = nodeClaim })
		}
	}
}
