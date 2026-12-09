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

// Package pod holds the pod store, its indexes, the held-only fields of what the provisioner decides about each pod and
// what the pod metrics have seen of it, and their handles. See pkg/state/AGENTS.md.
package pod

import (
	"context"
	"time"

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/bound"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about a pod.
//
// +state:derived:store=Pod,key=types.NamespacedName,object=*corev1.Pod
type Derived struct {
	// Volumes are the CSI drivers of the PVCs the pod mounts, by PVC, from the PVC store (DeriveVolumes): a PVC the store
	// doesn't hold, one not resolved yet, has none. A pod's contribution to its Node's usage reads its drivers from here.
	Volumes state.Map[types.NamespacedName, pvc.Driver]
	// Progress is what the pod metrics have seen of the pod, held on its entry through Progresses: it goes with the pod.
	//
	// +state:holds
	Progress Progress
	// Scheduling is what the provisioner decided about the pod, held on its entry through the Scheduling handle: it goes
	// with the pod, or once a pod of another UID takes its name.
	//
	// +state:holds
	Scheduling SchedulingFields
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

// Equal reports whether the fields are the same.
func (f SchedulingFields) Equal(o SchedulingFields) bool { return f == o }

// Update returns f, which sets the held-only field, as a state.Value does: the zero SchedulingFields zeroes it.
func (f SchedulingFields) Update(SchedulingFields, SchedulingFields) SchedulingFields { return f }

// Covers returns whether f sets anything.
func (f SchedulingFields) Covers(SchedulingFields) bool { return f != SchedulingFields{} }

// Index is an index of the pods by values of type V bound to the pod store, such as State.PodsByNode.
type Index[V comparable] = bound.Index[types.NamespacedName, *corev1.Pod, Derived, V]

// Progress is what the pod metrics have seen of a pod: whether they saw it pending, and whether they've observed its
// startup and its bound durations, each observed once.
type Progress struct {
	Pending bool
	Started bool
	Bound   bool
}

// Equal reports whether the progress is the same.
func (p Progress) Equal(o Progress) bool { return p == o }

// Update returns p, which sets the held-only field, as a state.Value does: the zero Progress zeroes it.
func (p Progress) Update(Progress, Progress) Progress { return p }

// Covers returns whether p records anything.
func (p Progress) Covers(Progress) bool { return p != Progress{} }

// Progresses is the handle of what the pod metrics have seen of each pod, for the pod metrics, its one writer: a
// held-only field of the pod's entry (+state:holds), read as Derived.Progress, so that it goes with the pod, or once
// a pod of another UID takes its name.
type Progresses struct {
	held *state.Holds[types.NamespacedName, types.NamespacedName, *corev1.Pod, Derived, Progress]
}

// Record holds progress on the pod's entry, the zero Progress ending what it held. It records nothing for a pod the
// store doesn't hold.
func (p *Progresses) Record(key types.NamespacedName, progress Progress) {
	if progress == (Progress{}) {
		p.held.Release(key)
		return
	}
	p.held.Set(key, []types.NamespacedName{key}, progress, 0,
		func(_ types.NamespacedName, e Entry) bool { return e.Object != nil })
}

// Store is the pods, by namespaced name: an object store.
type Store struct {
	Reader
	store *objectStore
	// byNode, byNamespacedNode and byDaemonSet are State.PodsByNode, PodsByNamespacedNode and PodsByDaemonSet, and
	// bySimulatedNodeClaim State.PodsBySimulatedNodeClaim: ByNode, ByNamespacedNode, ByDaemonSet and
	// BySimulatedNodeClaim, bound to the store.
	byNode               *Index[string]
	byNamespacedNode     *Index[NamespacedNode]
	byDaemonSet          *Index[types.NamespacedName]
	bySimulatedNodeClaim *Index[string]
	// scheduling is the held-only field of Derived.Scheduling, which the Scheduling handle writes.
	scheduling *state.Holds[types.NamespacedName, types.NamespacedName, *corev1.Pod, Derived, SchedulingFields]
	// progresses is the pod metrics' handle of Derived.Progress.
	progresses *Progresses
}

var (
	// ByNode indexes the pods by spec.nodeName.
	ByNode = state.IndexOn(func(_ types.NamespacedName, e Entry) []string {
		return lo.Ternary(e.Object.Spec.NodeName != "", []string{e.Object.Spec.NodeName}, nil)
	})
	// ByNamespacedNode indexes the pods bound to a Node by their namespace and spec.nodeName. A namespace's bound pods
	// are those under it on each Node, so a reader of a namespace's pods reads it Node by Node, rather than the index
	// holding every pod of a namespace under one value, whose keys each pod created or deleted in it would copy.
	ByNamespacedNode = state.IndexOn(func(_ types.NamespacedName, e Entry) []NamespacedNode {
		if e.Object.Spec.NodeName == "" {
			return nil
		}
		return []NamespacedNode{{Namespace: e.Object.Namespace, Node: e.Object.Spec.NodeName}}
	})
	// ByDaemonSet indexes the pods by the DaemonSet that controls them, whose newest pod DaemonSetPod samples.
	ByDaemonSet = state.IndexOn(func(_ types.NamespacedName, e Entry) []types.NamespacedName {
		if owner := metav1.GetControllerOf(e.Object); owner != nil && owner.Kind == "DaemonSet" {
			return []types.NamespacedName{{Namespace: e.Object.Namespace, Name: owner.Name}}
		}
		return nil
	})
	// byClaim indexes the pods by the PVCs they mount (MountedClaims), which a PVC's driver resolves to (Volumes).
	byClaim = state.IndexOn(MountedClaims)
	// BySimulatedNodeClaim indexes the pods by Derived.Scheduling.NodeClaim: the NodeClaim the provisioner's most recent
	// scheduling simulation of each placed it on.
	BySimulatedNodeClaim = state.IndexOn(func(_ types.NamespacedName, e Entry) []string {
		return lo.Ternary(e.Derived.Scheduling.NodeClaim != "", []string{e.Derived.Scheduling.NodeClaim}, nil)
	})
)

// New returns the pod store, which follows from, the newest version of each pod. It carries each PVC's driver to the
// Volumes of the pods that mount it: the pods whose mounted claims contain the PVC, a selector the PVC store's
// DerivedField resolves through byClaim, so that a pod that starts mounting a PVC gets its driver in its own write, and
// a PVC's driver changes only the pods that mount it.
func New(clk clock.Clock, from *overlay.Source, pvcs *pvc.Store) *Store {
	volumes := state.DerivedFieldOf[types.NamespacedName, *corev1.Pod](state.EntrySubset(pvcs.Reader),
		func(key types.NamespacedName, _ pvc.Entry) state.GenericSelector[types.NamespacedName] {
			return state.Containing(byClaim, key)
		},
		func(key types.NamespacedName, e pvc.Entry) state.Keyed[types.NamespacedName, pvc.Driver] {
			return state.Keyed[types.NamespacedName, pvc.Driver]{Key: key, Value: e.Object, Set: true}
		},
		func(d *Derived) *state.Map[types.NamespacedName, pvc.Driver] { return &d.Volumes })
	store := state.NewObjectStore[types.NamespacedName, *corev1.Pod, Derived](from, state.WithClock(clk),
		state.WithIndex(ByNode), state.WithIndex(ByNamespacedNode), state.WithIndex(ByDaemonSet), state.WithIndex(byClaim),
		state.WithIndex(BySimulatedNodeClaim), state.WithDerived(volumes))
	return &Store{
		Reader:               store.Reader,
		store:                store,
		byNode:               bound.New(ByNode, store.Reader),
		byNamespacedNode:     bound.New(ByNamespacedNode, store.Reader),
		byDaemonSet:          bound.New(ByDaemonSet, store.Reader),
		bySimulatedNodeClaim: bound.New(BySimulatedNodeClaim, store.Reader),
		scheduling:           Fields.Scheduling.Holds(store),
		progresses:           &Progresses{held: Fields.Progress.Holds(store)},
	}
}

// MountedClaims returns the PVCs a pod mounts, by namespaced name.
func MountedClaims(_ types.NamespacedName, e Entry) []types.NamespacedName {
	var claims []types.NamespacedName
	for _, v := range e.Object.Spec.Volumes {
		if name := volumeutil.PersistentVolumeClaimName(e.Object, v); name != "" {
			claims = append(claims, types.NamespacedName{Namespace: e.Object.Namespace, Name: name})
		}
	}
	return claims
}

// SchedulingOf returns what the provisioner decided about pod: its entry's Derived.Scheduling, if the store holds a pod
// of its UID, and none otherwise.
func (p *Store) SchedulingOf(pod *corev1.Pod) SchedulingFields {
	e, ok := p.Get(client.ObjectKeyFromObject(pod), client.UnsafeDisableDeepCopy)
	if !ok || e.Object.UID != pod.UID {
		return SchedulingFields{}
	}
	return e.Derived.Scheduling
}

// BySimulatedNodeClaim is BySimulatedNodeClaim bound to the store.
func (p *Store) BySimulatedNodeClaim() *Index[string] { return p.bySimulatedNodeClaim }

// Progresses is the pod metrics' handle of what they've seen of each pod.
func (p *Store) Progresses() *Progresses { return p.progresses }

// ByNode is ByNode bound to the store.
func (p *Store) ByNode() *Index[string] { return p.byNode }

// NamespacedNode is a namespace on a Node: the pods of the namespace bound to the Node.
type NamespacedNode struct {
	Namespace string
	Node      string
}

// ByNamespacedNode is ByNamespacedNode bound to the store.
func (p *Store) ByNamespacedNode() *Index[NamespacedNode] { return p.byNamespacedNode }

// ByDaemonSet is ByDaemonSet bound to the store.
func (p *Store) ByDaemonSet() *Index[types.NamespacedName] { return p.byDaemonSet }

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

// Scheduling is the handle of what the provisioner decides about each pod as it schedules it, a held-only field of the
// pod's entry (Derived.Scheduling), for the provisioner, its one writer, and the provisioning pod controller, which
// acks the pods the provisioner will schedule. Each write reads the pod's fields with their version, changes them, and
// sets them at that version, rereading on a Conflict, so that concurrent writes, such as an Ack racing a
// MarkDecisions, each set a time once and lose none. A pod the store doesn't hold has no fields, so a write for it does
// nothing.
type Scheduling struct {
	clock clock.Clock
	pods  *Store
}

// NewScheduling returns the Scheduling handle of the pods' Derived.Scheduling.
func NewScheduling(clk clock.Clock, pods *Store) *Scheduling {
	return &Scheduling{clock: clk, pods: pods}
}

// writeAttempts bounds the rereads of a write whose field another write moved since it read it.
const writeAttempts = 16

// write changes the pod's fields with change, and returns them as written, and whether they're the pod's: whether the
// pod store holds the pod, and the write didn't lose writeAttempts races. A change that leaves them as they were writes
// nothing, and returns them. change runs once per attempt, on the fields as that attempt read them.
func (p *Scheduling) write(pod types.NamespacedName, change func(*SchedulingFields)) (written SchedulingFields, ok bool) {
	held := p.pods.scheduling
	for range writeAttempts {
		e, exists := p.pods.Get(pod, client.UnsafeDisableDeepCopy)
		if !exists {
			return written, false
		}
		next := e.Derived.Scheduling
		if change(&next); next == e.Derived.Scheduling {
			return next, true
		}
		_, set, err := held.SetAt(state.VersionOf(e, Fields.Scheduling.Field), pod, []types.NamespacedName{pod}, next, 0,
			func(_ types.NamespacedName, e Entry) bool { return e.Object != nil })
		if err == nil {
			return next, set
		}
	}
	return written, false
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
