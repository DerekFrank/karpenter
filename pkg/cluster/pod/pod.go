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

// Package pod holds the pod store, its indexes, the store of what the provisioner decides about each pod, and its
// Scheduling handle. See pkg/state/AGENTS.md.
package pod

import (
	"context"
	"sync"
	"time"

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

// Entry is a pod's entry.
type Entry = state.Entry[*corev1.Pod, Derived]

// Derived are the fields derived about a pod.
type Derived struct {
	// Volumes are the CSI drivers of the PVCs the pod mounts, by PVC, from the PVC store (DeriveVolumes): a PVC the store
	// doesn't hold, one not resolved yet, has none. A pod's contribution to its Node's usage reads its drivers from here.
	Volumes state.Map[types.NamespacedName, pvc.Driver]
	// Progress is what the pod metrics have seen of the pod, held on its entry through Progresses: it goes with the pod.
	Progress Progress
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
type Index[V comparable] = state.Index[types.NamespacedName, *corev1.Pod, Derived, V]

// SchedulingRecord is what the provisioner decided about a pod, and the UID of the pod it decided it about, so that a
// pod recreated under the name never reads its predecessor's.
type SchedulingRecord struct {
	UID types.UID
	SchedulingFields
}

// SchedulingEntry is a pod's entry in the Schedulings store.
type SchedulingEntry = state.Entry[SchedulingRecord, struct{}]

// SchedulingIndex is an Index of the Schedulings by values of type V, such as State.PodsBySimulatedNodeClaim.
type SchedulingIndex[V comparable] = state.Index[types.NamespacedName, SchedulingRecord, struct{}, V]

// Schedulings is what the provisioner decided about each pod as it scheduled it, by the pod's namespaced name: a plain
// store that the Scheduling handle feeds. A pod's record drops once the pod is gone, or another pod takes its name.
// Read a pod's with Of.
type Schedulings struct {
	state.Reader[types.NamespacedName, SchedulingRecord, struct{}]
	store *state.Store[types.NamespacedName, SchedulingRecord, struct{}]
	// mu serializes the writes, each a read-modify-write of a pod's record: the Scheduling handle's Ack, MarkDecisions
	// and MapToNodeClaims, and the drop of a gone pod's record.
	mu sync.Mutex
	// bySimulatedNodeClaim is State.PodsBySimulatedNodeClaim.
	bySimulatedNodeClaim *SchedulingIndex[string]
}

// newSchedulings returns the Schedulings of pods, which drop each pod's record once pods no longer holds the pod, by
// UID.
func newSchedulings(pods *state.Store[types.NamespacedName, *corev1.Pod, Derived]) *Schedulings {
	store := state.NewStore[types.NamespacedName, SchedulingRecord, struct{}]()
	s := &Schedulings{
		Reader: store.Reader,
		store:  store,
		bySimulatedNodeClaim: state.NewIndex(store, func(_ types.NamespacedName, e SchedulingEntry) []string {
			return lo.Ternary(e.Object.NodeClaim != "", []string{e.Object.NodeClaim}, nil)
		}),
	}
	pods.Subscribe(func(c state.Change[types.NamespacedName, *corev1.Pod, Derived]) {
		if c.Exists {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, _, own := s.current(pods.Reader, c.Key); !own {
			s.store.Feed(c.Key, SchedulingRecord{})
		}
	})
	return s
}

// current returns the record of the pod pods holds under key, whether pods holds one, and whether the record is that
// pod's own, of its UID. Another record reads as the zero SchedulingRecord with the UID of the pod pods holds, from
// which a write starts. Call it with mu held.
func (s *Schedulings) current(pods state.Reader[types.NamespacedName, *corev1.Pod, Derived], key types.NamespacedName) (rec SchedulingRecord, held, own bool) {
	pod, held := pods.Get(key, client.UnsafeDisableDeepCopy)
	if !held {
		return SchedulingRecord{}, false, false
	}
	r, ok := s.Get(key, client.UnsafeDisableDeepCopy)
	if !ok || r.Object.UID != pod.Object.UID {
		return SchedulingRecord{UID: pod.Object.UID}, true, false
	}
	return r.Object, true, true
}

// Of returns what the provisioner decided about pod: the record of its namespaced name, if it's of pod's UID, and none
// otherwise.
func (s *Schedulings) Of(pod *corev1.Pod) SchedulingFields {
	r, ok := s.Get(client.ObjectKeyFromObject(pod), client.UnsafeDisableDeepCopy)
	if !ok || r.Object.UID != pod.UID {
		return SchedulingFields{}
	}
	return r.Object.SchedulingFields
}

// BySimulatedNodeClaim indexes the pods by the NodeClaim the provisioner's most recent scheduling simulation of each
// placed them on.
func (s *Schedulings) BySimulatedNodeClaim() *SchedulingIndex[string] { return s.bySimulatedNodeClaim }

// Progress is what the pod metrics have seen of a pod: whether they saw it pending, and whether they've observed its
// startup and its bound durations, each observed once.
type Progress struct {
	Pending bool
	Started bool
	Bound   bool
}

// Equal reports whether the progress is the same.
func (p Progress) Equal(o Progress) bool { return p == o }

// Progresses is the handle of what the pod metrics have seen of each pod, for the pod metrics, its one writer: a
// held-only field of the pod's entry (state.HeldField), read as Derived.Progress, so that it goes with the pod, or once
// a pod of another UID takes its name.
type Progresses struct {
	held *state.Derivation[types.NamespacedName, types.NamespacedName, *corev1.Pod, Derived, state.Value[Progress]]
}

// Record holds progress on the pod's entry, the zero Progress ending what it held. It records nothing for a pod the
// store doesn't hold.
func (p *Progresses) Record(key types.NamespacedName, progress Progress) {
	if progress == (Progress{}) {
		p.held.Release(key)
		return
	}
	p.held.Set(key, []types.NamespacedName{key}, state.Value[Progress]{V: progress}, 0,
		func(_ types.NamespacedName, e Entry) bool { return e.Object != nil })
}

// Store is the pods, by namespaced name: an object store, and the Schedulings of what the provisioner decided about
// each.
type Store struct {
	state.Reader[types.NamespacedName, *corev1.Pod, Derived]
	store *state.Store[types.NamespacedName, *corev1.Pod, Derived]
	// byNode, byNamespacedNode and byDaemonSet are State.PodsByNode, PodsByNamespacedNode and PodsByDaemonSet.
	byNode           *Index[string]
	byNamespacedNode *Index[NamespacedNode]
	byDaemonSet      *Index[types.NamespacedName]
	// byClaim indexes the pods by the PVCs they mount (MountedClaims), which a PVC's driver resolves to (DeriveVolumes).
	byClaim *Index[types.NamespacedName]
	// schedulings is what the provisioner decided about each pod.
	schedulings *Schedulings
	// progresses is the pod metrics' handle of Derived.Progress.
	progresses *Progresses
}

// New returns the pod store, which follows from, the newest version of each pod, and its Schedulings.
func New(clk clock.Clock, from *overlay.Source) *Store {
	store := state.NewObjectStore[types.NamespacedName, *corev1.Pod, Derived](from, state.WithClock(clk))
	return &Store{
		schedulings: newSchedulings(store),
		Reader:      store.Reader,
		store:       store,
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
		byClaim:    state.NewIndex(store, MountedClaims),
		progresses: &Progresses{held: state.HeldField(store, func(d *Derived) *Progress { return &d.Progress })},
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

// DeriveVolumes carries each PVC's driver to the Volumes of the pods that mount it: the pods whose mounted claims
// contain the PVC, a selector the PVC store's Derive resolves through byClaim, so that a pod that starts mounting a
// PVC gets its driver in its own write, and a PVC's driver changes only the pods that mount it.
func (p *Store) DeriveVolumes(pvcs *pvc.Store) {
	state.Derive(pvcs.Reader, p.store,
		func(key types.NamespacedName, _ pvc.Entry) state.GenericSelector[types.NamespacedName] {
			return state.Containing(p.byClaim, key)
		},
		func(key types.NamespacedName, e pvc.Entry) state.Keyed[types.NamespacedName, pvc.Driver] {
			return state.Keyed[types.NamespacedName, pvc.Driver]{Key: key, Value: e.Object, Set: true}
		},
		func(d *Derived) *state.Map[types.NamespacedName, pvc.Driver] { return &d.Volumes })
}

// Schedulings is what the provisioner decided about each pod.
func (p *Store) Schedulings() *Schedulings { return p.schedulings }

// Progresses is the pod metrics' handle of what they've seen of each pod.
func (p *Store) Progresses() *Progresses { return p.progresses }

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

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (p *Store) Start(ctx context.Context) error { return p.store.Start(ctx) }

// Close stops the store and its Schedulings.
func (p *Store) Close() {
	p.store.Close()
	p.schedulings.store.Close()
}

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

// Scheduling is the handle of what the provisioner decides about each pod as it schedules it, the pod's record in the
// Schedulings, for the provisioner, its one writer, and the provisioning pod controller, which acks the pods the
// provisioner will schedule. Each write reads the pod's record, changes its fields and feeds them under the
// Schedulings' mutex, so that concurrent writes, such as an Ack racing a MarkDecisions, each set a time once and lose
// none. A pod the store doesn't hold has no record, so a write for it does nothing.
type Scheduling struct {
	clock clock.Clock
	pods  *Store
}

// NewScheduling returns the Scheduling handle of the pods' Schedulings.
func NewScheduling(clk clock.Clock, pods *Store) *Scheduling {
	return &Scheduling{clock: clk, pods: pods}
}

// write changes the pod's fields with change, and returns them as written, and whether the pod store holds the pod. A
// change that leaves them as they were writes nothing, and returns them.
func (p *Scheduling) write(pod types.NamespacedName, change func(*SchedulingFields)) (written SchedulingFields, ok bool) {
	s := p.pods.schedulings
	// Most writes change nothing, such as an ack of a pod acked already, so a read without the mutex rules them out
	// first.
	shared, exists := p.pods.Get(pod, client.UnsafeDisableDeepCopy)
	if !exists {
		return written, false
	}
	next := s.Of(shared.Object)
	if change(&next); next == s.Of(shared.Object) {
		return next, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, held, _ := s.current(p.pods.Reader, pod)
	if !held {
		return written, false
	}
	next = cur.SchedulingFields
	if change(&next); next == cur.SchedulingFields {
		return next, true
	}
	s.store.Feed(pod, lo.Ternary(next == SchedulingFields{}, SchedulingRecord{}, SchedulingRecord{UID: cur.UID, SchedulingFields: next}))
	return next, true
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
