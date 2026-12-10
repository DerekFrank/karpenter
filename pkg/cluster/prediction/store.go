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

package prediction

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/state"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction/internal/records"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// SupportedTargets are the workload kinds a pod can be resolved to through its owners, so the only kinds a prediction
// can apply to. Pods of other workloads, e.g. an Argo Rollout, resolve to their ReplicaSet or to no target.
var SupportedTargets = sets.New(
	schema.GroupKind{Group: "apps", Kind: "Deployment"},
	schema.GroupKind{Group: "apps", Kind: "ReplicaSet"},
	schema.GroupKind{Group: "apps", Kind: "StatefulSet"},
	schema.GroupKind{Group: "apps", Kind: "DaemonSet"},
	schema.GroupKind{Group: "", Kind: "ReplicationController"},
	schema.GroupKind{Group: "batch", Kind: "Job"},
	schema.GroupKind{Group: "batch", Kind: "CronJob"},
)

// WorkloadReference identifies the workload a prediction applies to by name rather than UID, matching how a VPA targets
// workloads, so a workload that's deleted and recreated with the same name keeps its prediction.
type WorkloadReference = records.WorkloadReference

// Prediction holds the predicted resource requests for all containers of a workload.
// Maps container name to its predicted resource requests.
type Prediction = records.Prediction

// Store is the read view of the predictions, a state store of each prediction source's record, by source, which its
// Writer feeds. A workload's active prediction is its strongest source's, by VPA's tie-breaking semantics: the earliest
// creation time wins, then the lexicographically smallest name. Readers, such as the provisioner and disruption, take
// the Store; cluster.New builds it, WithPredictions.
type Store struct {
	records *records.Store
	// kubeClient resolves a pod's owners to the workload its prediction is stored under
	kubeClient    client.Reader
	hydrationCh   chan struct{}
	hydrationOnce sync.Once
	targetKinds   sets.Set[schema.GroupKind]
	// write serializes the Writer's writes, each a read of a source's record and a feed of the next, and of the
	// active predictions they report changed.
	write sync.Mutex
}

// SourceEvent is the event a prediction source's writer decided on for a source, such as a VPA whose prediction it
// stored, at the source's resourceVersion: it's recorded on the store, so that the writer, a hydrator, writes nothing
// to the API server, and a gated controller publishes it once per Version.
type SourceEvent struct {
	Source  types.NamespacedName
	Version string
	Event   events.Event
}

// events returns the event recorded for each source (Writer.RecordEvent), ordered by source.
func (s *Store) events() []SourceEvent {
	var out []SourceEvent
	for source, e := range s.records.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Event != nil {
			out = append(out, sourceEventOf(source, e.Object.Event))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Source.String() < out[j].Source.String() })
	return out
}

// Event returns the event recorded for source, and whether there is one.
func (s *Store) Event(source types.NamespacedName) (SourceEvent, bool) {
	e, ok := s.records.Get(source, client.UnsafeDisableDeepCopy)
	if !ok || e.Object.Event == nil {
		return SourceEvent{}, false
	}
	return sourceEventOf(source, e.Object.Event), true
}

// EventSource enqueues each source, by its namespaced name, whose recorded event appears, goes, or moves to another
// version, for the controller that publishes them.
func (s *Store) EventSource() source.SyncingSource {
	return s.records.Source(state.SubsetOf(s.records.Reader, records.EventVersionOf))
}

func sourceEventOf(source types.NamespacedName, e *records.Event) SourceEvent {
	return SourceEvent{Source: source, Version: e.Version, Event: e.Event}
}

// Writer is the write handle of a Store, for its one prediction source, such as the VPA feed: it sets and deletes the
// predictions, marks the store hydrated, and records the source's events. Readers, such as the provisioner and
// disruption, take the Store.
//
//storelint:hydrator
type Writer struct {
	s *Store
}

// NewWriter returns the write handle of s, for its prediction source.
func NewWriter(s *Store) *Writer { return &Writer{s: s} }

// RegisterTargetKinds makes the store resolve pods to the workload kinds, registering the informers of their owners.
func (w *Writer) RegisterTargetKinds(ctx context.Context, informers cache.Informers, kinds ...schema.GroupKind) error {
	return w.s.registerTargetKinds(ctx, informers, kinds...)
}

// MarkHydrated marks the store hydrated, once the source has listed what it predicts from.
func (w *Writer) MarkHydrated() { w.s.markHydrated() }

// Reset removes all predictions, and their events, and reports whether any were active.
func (w *Writer) Reset() bool { return w.s.reset() }

// Set stores a prediction from the given source for the given workload and reports whether the active prediction of
// any workload changed. If the source previously targeted a different workload, the old entry is removed.
func (w *Writer) Set(source types.NamespacedName, workload WorkloadReference, p *Prediction, createdAt time.Time) bool {
	return w.s.set(source, workload, p, createdAt)
}

// Delete removes the prediction from the given source, and its event, and reports whether the workload's active
// prediction changed.
func (w *Writer) Delete(source types.NamespacedName) bool { return w.s.delete(source, nil) }

// DeleteWithEvent removes the prediction from the given source and records e as the event decided for it at version,
// in one write, so that the event's publisher never sees the source's record go between the two, and reports whether
// the workload's active prediction changed.
func (w *Writer) DeleteWithEvent(source types.NamespacedName, version string, e events.Event) bool {
	return w.s.delete(source, &records.Event{Version: version, Event: e})
}

// RecordEvent records e as the event decided for source at version, replacing the one recorded before.
func (w *Writer) RecordEvent(source types.NamespacedName, version string, e events.Event) {
	w.s.write.Lock()
	defer w.s.write.Unlock()
	r := w.s.record(source)
	r.Event = &records.Event{Version: version, Event: e}
	w.s.records.Feed(source, r)
}

// NewStore returns an empty prediction store, which resolves pods' owners through kubeClient. cluster.New builds the
// operator's, WithPredictions; a spec builds its own.
func NewStore(kubeClient client.Reader) *Store {
	return &Store{
		records:     records.New(),
		kubeClient:  kubeClient,
		hydrationCh: make(chan struct{}),
		targetKinds: sets.New[schema.GroupKind](),
	}
}

// Close stops the store, as cluster.State.Close does every store it holds.
func (s *Store) Close() { s.records.Close() }

func (s *Store) registerTargetKinds(ctx context.Context, informers cache.Informers, kinds ...schema.GroupKind) error {
	for _, kind := range kinds {
		if !SupportedTargets.Has(kind) {
			return serrors.Wrap(fmt.Errorf("unsupported prediction target kind"), "kind", kind.Kind)
		}
		s.targetKinds.Insert(kind)
		var owner schema.GroupVersionKind
		switch kind {
		case schema.GroupKind{Group: "apps", Kind: "Deployment"}:
			owner = appsv1.SchemeGroupVersion.WithKind("ReplicaSet")
		case schema.GroupKind{Group: "batch", Kind: "CronJob"}:
			owner = batchv1.SchemeGroupVersion.WithKind("Job")
		default:
			continue
		}
		obj := &metav1.PartialObjectMetadata{}
		obj.SetGroupVersionKind(owner)
		if _, err := informers.GetInformer(ctx, obj); err != nil {
			return serrors.Wrap(fmt.Errorf("registering owner informer, %w", err), "kind", owner.Kind)
		}
	}
	return nil
}

func (s *Store) markHydrated() {
	s.hydrationOnce.Do(func() { close(s.hydrationCh) })
}

// Hydrated returns whether a prediction source has marked the store hydrated (Writer.MarkHydrated), once it has listed what
// it predicts from. cluster.State's startup gate waits for it, with the PredictionEnabled feature gate.
func (s *Store) Hydrated() bool {
	select {
	case <-s.hydrationCh:
		return true
	default:
		return false
	}
}

// activeWorkloads returns the number of workloads with an active prediction.
func (s *Store) activeWorkloads() int {
	workloads := sets.New[WorkloadReference]()
	for _, e := range s.records.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Prediction != nil {
			workloads.Insert(e.Object.Workload)
		}
	}
	return len(workloads)
}

// predicts returns whether any workload has an active prediction.
func (s *Store) predicts() bool {
	for _, e := range s.records.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Prediction != nil {
			return true
		}
	}
	return false
}

// record returns source's record, the zero one if it has none.
func (s *Store) record(source types.NamespacedName) records.Record {
	e, _ := s.records.Get(source, client.UnsafeDisableDeepCopy)
	return e.Object
}

// reset removes all predictions, and their events, and reports whether any were active.
func (s *Store) reset() bool {
	s.write.Lock()
	defer s.write.Unlock()
	changed := s.predicts()
	var sources []types.NamespacedName
	for source := range s.records.List(client.UnsafeDisableDeepCopy) {
		sources = append(sources, source)
	}
	for _, source := range sources {
		s.records.Feed(source, records.Record{})
	}
	return changed
}

// set stores a prediction from the given source for the given workload and reports whether the active prediction of any
// workload changed. If the source previously targeted a different workload, the old entry is removed.
func (s *Store) set(source types.NamespacedName, workload WorkloadReference, p *Prediction, createdAt time.Time) bool {
	s.write.Lock()
	defer s.write.Unlock()
	prev := s.record(source)
	moved := prev.Prediction != nil && prev.Workload != workload
	var beforePrev *Prediction
	if moved {
		beforePrev, _ = s.active(prev.Workload)
	}
	before, _ := s.active(workload)
	next := prev
	next.Workload, next.Prediction, next.CreatedAt = workload, p, createdAt
	s.records.Feed(source, next)
	after, _ := s.active(workload)
	changed := false
	if moved {
		afterPrev, _ := s.active(prev.Workload)
		changed = !equality.Semantic.DeepEqual(beforePrev, afterPrev)
	}
	// Compare by value since sources recompute their prediction on every update, even when it's unchanged
	return !equality.Semantic.DeepEqual(before, after) || changed
}

// delete removes the prediction from the given source, and its event, recording event in its place if it isn't nil,
// and reports whether the workload's active prediction changed. If other sources target the same workload, the
// next-strongest is automatically promoted.
func (s *Store) delete(source types.NamespacedName, event *records.Event) bool {
	s.write.Lock()
	defer s.write.Unlock()
	prev := s.record(source)
	before, _ := s.active(prev.Workload)
	s.records.Feed(source, records.Record{Event: event})
	if prev.Prediction == nil {
		return false
	}
	after, _ := s.active(prev.Workload)
	return !equality.Semantic.DeepEqual(before, after)
}

// Get returns the active (strongest) prediction for the given workload.
// Callers should not mutate the returned Prediction.
func (s *Store) Get(workload WorkloadReference) (*Prediction, bool) {
	return s.active(workload)
}

// active returns the prediction of the workload's strongest source, from the sources the store indexes under it.
func (s *Store) active(workload WorkloadReference) (*Prediction, bool) {
	var strongest records.Record
	var strongestSource types.NamespacedName
	found := false
	for source, e := range records.ByWorkload.List(s.records.Reader, workload, client.UnsafeDisableDeepCopy) {
		// A record that changed since the index's keys were read may no longer apply to the workload.
		if r := e.Object; r.Prediction != nil && r.Workload == workload && (!found || stronger(source, r, strongestSource, strongest)) {
			strongest, strongestSource, found = r, source, true
		}
	}
	if !found {
		return nil, false
	}
	return strongest.Prediction, true
}

// stronger returns whether source a's record a wins over source b's record b: the earlier creation time, then the
// lexicographically smaller name.
func stronger(aSource types.NamespacedName, a records.Record, bSource types.NamespacedName, b records.Record) bool {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return a.CreatedAt.Before(b.CreatedAt)
	}
	return aSource.String() < bSource.String()
}

var podCountOne = resource.MustParse("1")

// OwnerResolutions is only valid for a single scheduling run, since owners come and go, e.g. a new ReplicaSet on every
// rollout.
type OwnerResolutions map[types.UID]WorkloadReference

// PredictedRequests returns the total resource requests of the pods with predictions applied. For each container with
// a prediction, it replaces current requests with the predicted value. Containers without a prediction, and pods
// whose workload has no prediction, keep their current requests. cachedOwnerResolutions may be nil.
func (s *Store) PredictedRequests(ctx context.Context, cachedOwnerResolutions OwnerResolutions, pods ...*corev1.Pod) corev1.ResourceList {
	if !s.predicts() {
		return resources.RequestsForPods(pods...)
	}
	return resources.Merge(lo.Map(pods, func(pod *corev1.Pod, _ int) corev1.ResourceList {
		workload, ok := s.resolveWorkload(ctx, pod, cachedOwnerResolutions)
		if !ok {
			return resources.RequestsForPods(pod)
		}
		pred, ok := s.Get(workload)
		if !ok {
			return resources.RequestsForPods(pod)
		}
		result := resources.RequestsForSpec(&corev1.PodSpec{
			Containers:     applyPredictions(pod.Spec.Containers, pred),
			InitContainers: applyPredictions(pod.Spec.InitContainers, pred),
			Overhead:       pod.Spec.Overhead,
			Resources:      pod.Spec.Resources,
		})
		result[corev1.ResourcePods] = podCountOne
		return result
	})...)
}

// resolveWorkload resolves a pod to the workload its prediction is stored under, which is always one of
// SupportedTargets. Keep the two in sync.
func (s *Store) resolveWorkload(ctx context.Context, pod *corev1.Pod, cachedOwnerResolutions OwnerResolutions) (WorkloadReference, bool) {
	ref := metav1.GetControllerOfNoCopy(pod)
	if ref == nil {
		return WorkloadReference{}, false
	}
	if workload, ok := cachedOwnerResolutions[ref.UID]; ok {
		return workload, workload != WorkloadReference{}
	}
	var workloadRef *metav1.OwnerReference
	switch ref.Kind {
	case "ReplicaSet":
		if !s.targetKinds.Has(schema.GroupKind{Group: "apps", Kind: "Deployment"}) {
			workloadRef = ref
			break
		}
		rs := &metav1.PartialObjectMetadata{}
		rs.SetGroupVersionKind(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "ReplicaSet"})
		if err := s.kubeClient.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: ref.Name}, rs); err != nil {
			if !apierrors.IsNotFound(err) {
				log.FromContext(ctx).WithValues("Pod", klog.KObj(pod), "ReplicaSet", klog.KRef(pod.Namespace, ref.Name)).V(1).Info("failed resolving pod owner, skipping prediction", "error", err)
			}
			break
		}
		workloadRef = ref
		if owner := metav1.GetControllerOfNoCopy(rs); owner != nil && owner.Kind == "Deployment" {
			workloadRef = owner
		}
	case "StatefulSet", "DaemonSet", "ReplicationController":
		workloadRef = ref
	case "Job":
		if !s.targetKinds.Has(schema.GroupKind{Group: "batch", Kind: "CronJob"}) {
			workloadRef = ref
			break
		}
		job := &metav1.PartialObjectMetadata{}
		job.SetGroupVersionKind(schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"})
		if err := s.kubeClient.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: ref.Name}, job); err != nil {
			if !apierrors.IsNotFound(err) {
				log.FromContext(ctx).WithValues("Pod", klog.KObj(pod), "Job", klog.KRef(pod.Namespace, ref.Name)).V(1).Info("failed resolving pod owner, skipping prediction", "error", err)
			}
			break
		}
		workloadRef = ref
		if owner := metav1.GetControllerOfNoCopy(job); owner != nil && owner.Kind == "CronJob" {
			workloadRef = owner
		}
	}
	var workload WorkloadReference
	if workloadRef != nil {
		workload = WorkloadReference{
			GroupKind:      schema.FromAPIVersionAndKind(workloadRef.APIVersion, workloadRef.Kind).GroupKind(),
			NamespacedName: types.NamespacedName{Namespace: pod.Namespace, Name: workloadRef.Name},
		}
	}
	if !s.targetKinds.Has(workload.GroupKind) {
		if cachedOwnerResolutions != nil {
			cachedOwnerResolutions[ref.UID] = WorkloadReference{}
		}
		return WorkloadReference{}, false
	}
	if cachedOwnerResolutions != nil {
		cachedOwnerResolutions[ref.UID] = workload
	}
	return workload, true
}

func applyPredictions(containers []corev1.Container, pred *Prediction) []corev1.Container {
	result := make([]corev1.Container, len(containers))
	for i, c := range containers {
		result[i] = c
		predicted, ok := pred.Containers[c.Name]
		if !ok {
			continue
		}
		merged := make(corev1.ResourceList, len(c.Resources.Requests)+len(predicted))
		maps.Copy(merged, c.Resources.Requests)
		maps.Copy(merged, predicted)
		result[i].Resources = corev1.ResourceRequirements{Requests: merged, Limits: c.Resources.Limits}
	}
	return result
}
