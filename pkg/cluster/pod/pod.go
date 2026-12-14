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

// Package pod holds the pod store, its indexes, the note fields of what the provisioner decides about each pod and
// what the pod metrics have seen of it, and their handles. See pkg/cluster/AGENTS.md.
package pod

import (
	"iter"
	"sync/atomic"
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

	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

// Derived are the fields derived about a pod.
//
// +state:derived:store=Pod,key=types.NamespacedName,object=*corev1.Pod,notes=Notes
type Derived struct {
	// Volumes are the CSI drivers of the PVCs the pod mounts, by PVC, from the PVC store (DeriveVolumes): a PVC the store
	// doesn't hold, one not resolved yet, has none. A pod's contribution to its Node's usage reads its drivers from here.
	Volumes state.Map[types.NamespacedName, pvc.Driver]
}

// Notes are the records about a pod that no rebuild from the objects reproduces: what Karpenter decided about it, and
// what the pod metrics have seen of it.
type Notes struct {
	// Progress is what the pod metrics have seen of the pod, noted on its entry through Progresses: it goes with the pod.
	//
	// +state:notes
	Progress Progress
	// Scheduling is when the provisioner first saw and first decided on the pod, noted on its entry through the
	// Scheduling handle: it goes with the pod, or once a pod of another UID takes its name.
	//
	// +state:notes
	Scheduling SchedulingTimes
	// Placement is where the provisioner's scheduling simulations placed the pod, noted on its entry through the
	// Scheduling handle: it goes with the pod, or once a pod of another UID takes its name.
	//
	// +state:notes
	Placement Placement
}

// SchedulingTimes are when Karpenter first saw a pod as pending and first decided on it as it schedules it: the field,
// and what the Scheduling handle jots on it, which sets each time once, the first time.
//
// +state:equal
type SchedulingTimes struct {
	// AckedAt is when the provisioner first saw the pod as pending.
	AckedAt time.Time
	// DecidedAt is when the provisioner first decided whether the pod could schedule.
	DecidedAt time.Time
	// decision is which of the Scheduling handles' decisions set DecidedAt, so that of two decisions at one instant, the one whose
	// jot set it can tell, and only it observes the decision latency.
	decision uint64
}

// Update returns field with each time of s that field hasn't set yet: the first jot of a time wins. The zero
// SchedulingTimes clears them.
func (s SchedulingTimes) Update(field, _ SchedulingTimes) SchedulingTimes {
	if s.Equal(SchedulingTimes{}) {
		return SchedulingTimes{}
	}
	field.AckedAt = lo.Ternary(field.AckedAt.IsZero(), s.AckedAt, field.AckedAt)
	if field.DecidedAt.IsZero() {
		field.DecidedAt, field.decision = s.DecidedAt, s.decision
	}
	return field
}

// Placement is where Karpenter's scheduling simulations placed a pod: the field, and what the Scheduling handle jots
// on it, which replaces it, keeping the first SchedulableAt and, for a jot of none, the NodeClaim.
//
// +state:equal
type Placement struct {
	// SchedulableAt is when a scheduling simulation first fit the pod to a node, until one fails it.
	SchedulableAt time.Time
	// NodeClaim is the NodeClaim the most recent scheduling simulation placed the pod on.
	NodeClaim string
}

// Update returns p in place of field, keeping field's SchedulableAt once it's set, and its NodeClaim for a p of none.
// The zero Placement, a simulation failing the pod, clears it.
func (p Placement) Update(field, _ Placement) Placement {
	if p.Equal(Placement{}) {
		return Placement{}
	}
	p.SchedulableAt = lo.Ternary(field.SchedulableAt.IsZero(), p.SchedulableAt, field.SchedulableAt)
	p.NodeClaim = lo.Ternary(p.NodeClaim == "", field.NodeClaim, p.NodeClaim)
	return p
}

// Progress is what the pod metrics have seen of a pod: whether they saw it pending, and whether they've observed its
// startup and its bound durations, each observed once.
//
// +state:contribution=value
type Progress struct {
	Pending bool
	Started bool
	Bound   bool
}

// Progresses is the handle of what the pod metrics have seen of each pod, for the pod metrics, its one writer: a
// note field of the pod's entry (+state:notes), read as Notes.Progress, so that it goes with the pod, or once
// a pod of another UID takes its name.
type Progresses struct {
	notes *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Progress, Progress]
}

// NewProgresses returns the handle of the pods' Notes.Progress, noted through notes, Writers.Progress.
func NewProgresses(notes *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Progress, Progress]) *Progresses {
	return &Progresses{notes: notes}
}

// Record notes progress on the pod's entry, which it replaces, the zero Progress clearing it. It records nothing for a
// pod the store doesn't hold.
func (p *Progresses) Record(key types.NamespacedName, progress Progress) {
	p.notes.Jot(key, progress)
}

var (
	// ByNode indexes the pods by spec.nodeName.
	ByNode = state.IndexOn(func(_ types.NamespacedName, e Entry) []string {
		if e.Object.Spec.NodeName == "" {
			return nil
		}
		return []string{e.Object.Spec.NodeName}
	})
	// ByBoundNamespace indexes the pods bound to a Node by their namespace, so that a reader of a namespace's bound
	// pods, such as a topology group counting the pods it selects, reads them in O(its pods), whatever the Nodes. A
	// namespace of many pods holds their keys in a persistent set, so a pod created or deleted in it copies O(log n) of
	// them.
	ByBoundNamespace = state.IndexOn(func(_ types.NamespacedName, e Entry) []string {
		if e.Object.Spec.NodeName == "" {
			return nil
		}
		return []string{e.Object.Namespace}
	})
	// ByDaemonSet indexes the pods by the DaemonSet that controls them, whose newest pod DaemonSetPod samples.
	ByDaemonSet = state.IndexOn(func(_ types.NamespacedName, e Entry) []types.NamespacedName {
		if owner := metav1.GetControllerOfNoCopy(e.Object); owner != nil && owner.Kind == "DaemonSet" {
			return []types.NamespacedName{{Namespace: e.Object.Namespace, Name: owner.Name}}
		}
		return nil
	})
	// byClaim indexes the pods by the PVCs they mount (MountedClaims), which a PVC's driver resolves to (Volumes).
	byClaim = state.IndexOn(MountedClaims)
	// BySimulatedNodeClaim indexes the pods by Notes.Scheduling.NodeClaim: the NodeClaim the provisioner's most recent
	// scheduling simulation of each placed it on.
	BySimulatedNodeClaim = state.IndexOn(func(_ types.NamespacedName, e Entry) []string {
		if e.Notes.Placement.NodeClaim == "" {
			return nil
		}
		return []string{e.Notes.Placement.NodeClaim}
	})
	// byProvisionable indexes the pods that wait for the provisioner (IsProvisionable) under one value, so that a pass
	// reads them (Provisionable) in O(pending), whatever the pods bound.
	byProvisionable = state.IndexOn(func(_ types.NamespacedName, e Entry) []provisionable {
		if !IsProvisionable(e.Object) {
			return nil
		}
		return waiting
	})
)

// provisionable is the one value byProvisionable indexes a pod under.
type provisionable struct{}

// waiting is a waiting pod's values in byProvisionable, shared, never changed.
var waiting = []provisionable{{}}

// IsProvisionable returns whether the pod waits for the provisioner: it's unbound, and provisionable
// (podutils.IsProvisionable).
func IsProvisionable(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && podutils.IsProvisionable(pod)
}

// Provisionable returns the pods that wait for the provisioner (IsProvisionable), read from pods' byProvisionable, in
// O(pending). The index's keys may be older than an entry, so it re-checks each.
func Provisionable(pods Reader) iter.Seq2[types.NamespacedName, Entry] {
	return func(yield func(types.NamespacedName, Entry) bool) {
		for k, e := range byProvisionable.List(pods, provisionable{}) {
			if IsProvisionable(e.Object) && !yield(k, e) {
				return
			}
		}
	}
}

// New returns the pod store, which follows from, the newest version of each pod, and the Writers of its note fields. It carries each PVC's driver to the
// Volumes of the pods that mount it: the pods whose mounted claims contain the PVC, a selector the PVC store's
// Deriver resolves through byClaim, so that a pod that starts mounting a PVC gets its driver in its own write, and
// a PVC's driver changes only the pods that mount it.
//
//statelint:builder
func New(g *state.Gate, clk clock.Clock, from *overlay.Source, pvcs pvc.Reader) (*Store, Writers) {
	w := Writers{Scheduling: state.NotetakerOf(Fields.Scheduling), Placement: state.NotetakerOf(Fields.Placement),
		Progress: state.NotetakerOf(Fields.Progress)}
	volumes := state.DeriverOf(state.ObjectSubset(pvcs),
		func(key types.NamespacedName, _ state.Object[pvc.Driver]) state.GenericSelector[types.NamespacedName] {
			return state.Containing(byClaim, key)
		},
		func(key types.NamespacedName, o state.Object[pvc.Driver]) state.Keyed[types.NamespacedName, pvc.Driver] {
			return state.Keyed[types.NamespacedName, pvc.Driver]{Key: key, Value: o.Object, Set: true}
		},
		Fields.Volumes)
	return state.NewObjectStore[types.NamespacedName, *corev1.Pod, Derived, Notes](from, g, state.WithClock(clk),
		state.WithIndex(ByNode), state.WithIndex(ByBoundNamespace), state.WithIndex(ByDaemonSet), state.WithIndex(byClaim),
		state.WithIndex(BySimulatedNodeClaim), state.WithIndex(byProvisionable), state.WithDeriver(volumes),
		state.WithNotetaker(w.Scheduling), state.WithNotetaker(w.Placement), state.WithNotetaker(w.Progress)), w
}

// Writers are the writers of the pods' note fields, each field's one writer, which New attaches to the store it builds
// and cluster.State hands to the controllers that write them.
type Writers struct {
	// Scheduling writes when the provisioner first saw and decided on each pod (Scheduling).
	Scheduling *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, SchedulingTimes, SchedulingTimes]
	// Placement writes where the provisioner placed each pod (Scheduling).
	Placement *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Placement, Placement]
	// Progress writes what the pod metrics have seen of each pod (Progresses).
	Progress *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Progress, Progress]
}

// MountedClaims returns the PVCs a pod mounts, by namespaced name.
func MountedClaims(_ types.NamespacedName, e Entry) []types.NamespacedName { return ClaimsOf(e.Object) }

// ClaimsOf returns the PVCs pod mounts, by namespaced name.
func ClaimsOf(pod *corev1.Pod) []types.NamespacedName {
	var claims []types.NamespacedName
	for _, v := range pod.Spec.Volumes {
		if name := volumeutil.PersistentVolumeClaimName(pod, v); name != "" {
			claims = append(claims, types.NamespacedName{Namespace: pod.Namespace, Name: name})
		}
	}
	return claims
}

// UsageInputs are what a pod's contribution to its Node's usage reads of its entry: the pod, by identity, and the
// drivers of the PVCs it mounts, a persistent Map, also by identity, so that a write of the pod's other fields, such as
// what the pod metrics have seen of it or what the provisioner decided about it, compares a pointer and a Map's root, and
// recomputes nothing.
//
// +state:equal
type UsageInputs struct {
	Pod     *corev1.Pod
	Volumes state.Map[types.NamespacedName, pvc.Driver]
}

// UsageInputsOf is the UsageInputs of a pod's entry.
func UsageInputsOf(_ types.NamespacedName, e Entry) UsageInputs {
	return UsageInputs{Pod: e.Object, Volumes: e.Derived.Volumes}
}

// DaemonSetPod returns a copy of the DaemonSet's newest pod, a sample of its current template, or nil if cluster
// state holds none, read from pods' ByDaemonSet, which it ranges whole: a scheduling pass reads it through
// daemonset.Pod, which reads the DaemonSet's Latest pod by key, and comes here only once that pod is gone. A pod
// samples its DaemonSet until it's gone, or until the garbage collector orphans it from a DaemonSet deleted without its
// pods.
func DaemonSetPod(pods Reader, daemonSet *appsv1.DaemonSet) *corev1.Pod {
	var newest *corev1.Pod
	for _, e := range ByDaemonSet.List(pods, client.ObjectKeyFromObject(daemonSet)) {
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

// BoundTo returns the store's pods bound to the Node named nodeName, read from pods' ByNode, or none for "", a node
// in flight.
func BoundTo(pods Reader, nodeName string) []*corev1.Pod {
	if nodeName == "" {
		return nil
	}
	return state.Objects(ByNode.List(pods, nodeName))
}

// Scheduling is the handle of what the provisioner decides about each pod as it schedules it, the note fields
// Notes.Scheduling and Notes.Placement of the pod's entry, for the provisioner, its one writer, and the provisioning
// pod controller, which acks the pods the provisioner will schedule. Each jot folds into the pod's fields under the
// store's lock (SchedulingTimes, Placement), so that concurrent writes, such as an Ack racing a MarkDecisions, each set
// a time once and lose none. A pod the store doesn't hold has no fields, so a write for it does nothing.
type Scheduling struct {
	clock     clock.Clock
	times     *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, SchedulingTimes, SchedulingTimes]
	placement *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Placement, Placement]
}

// NewScheduling returns the Scheduling handle of the pods' Notes.Scheduling and Notes.Placement, noted through times,
// Writers.Scheduling, and placement, Writers.Placement.
func NewScheduling(clk clock.Clock, times *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, SchedulingTimes, SchedulingTimes],
	placement *state.Notetaker[types.NamespacedName, *corev1.Pod, Derived, Notes, Placement, Placement]) *Scheduling {
	return &Scheduling{clock: clk, times: times, placement: placement}
}

// Ack records when the provisioner first saw each pod as pending.
func (p *Scheduling) Ack(pods ...*corev1.Pod) {
	now := p.clock.Now()
	for _, pod := range pods {
		p.times.Jot(client.ObjectKeyFromObject(pod), SchedulingTimes{AckedAt: now})
	}
}

// MarkDecisions records when the provisioner first tried to schedule each pod, and when a simulation first fit each
// pod for the pod metrics, and maps each pod to the NodeClaim it was simulated against. It observes each pod's decision
// latency once.
func (p *Scheduling) MarkDecisions(podErrors map[*corev1.Pod]error, npPods map[string][]*corev1.Pod, ncPods map[string][]*corev1.Pod) {
	now := p.clock.Now()
	for pod := range podErrors {
		p.markDecision(client.ObjectKeyFromObject(pod), now, Placement{})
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
			p.markDecision(client.ObjectKeyFromObject(pod), now, Placement{SchedulableAt: now})
		}
	}
	p.MapToNodeClaims(ncPods)
}

// decisions numbers the decisions every Scheduling handle jots, from 1 (SchedulingTimes.decision), so that two handles'
// decisions are told apart too.
var decisions atomic.Uint64

// markDecision jots the placement on the pod, records now as when the pod was first decided on, and observes the
// decision latency from the pod's ack the first time: when the jot's decision is the one that set DecidedAt.
func (p *Scheduling) markDecision(pod types.NamespacedName, now time.Time, placement Placement) {
	p.placement.Jot(pod, placement)
	decision := decisions.Add(1)
	written, ok := p.times.Jot(pod, SchedulingTimes{DecidedAt: now, decision: decision})
	// We should have ACK'd the pod.
	if ok && written.decision == decision && !written.AckedAt.IsZero() {
		SchedulingDecisionSeconds.Observe(p.clock.Since(written.AckedAt).Seconds(), nil)
	}
}

// MapToNodeClaims maps each pod to the NodeClaim it was simulated against, by the NodeClaim's name.
func (p *Scheduling) MapToNodeClaims(ncPods map[string][]*corev1.Pod) {
	for nodeClaim, pods := range ncPods {
		for _, pod := range pods {
			p.placement.Jot(client.ObjectKeyFromObject(pod), Placement{NodeClaim: nodeClaim})
		}
	}
}
