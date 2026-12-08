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

package daemonset

import (
	"maps"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/operator/logging"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	daemonsetutils "sigs.k8s.io/karpenter/pkg/utils/daemonset"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Template is what a DaemonSet's pods schedule by, the Tile of its entry a node's daemon overhead reads: its pod
// template's tolerations, node selector and required node affinity, and its requests, Latest's while it samples a pod,
// and else the template's with its overhead. Its status, which changes as its pods start, isn't part of it.
//
// While Latest samples a pod, the tolerations add those the DaemonSet controller adds to every pod it creates, as the
// pod it samples carries them; the node selector and required node affinity are the template's, which the DaemonSet
// controller replaces on each pod with a match of its Node's name.
type Template struct {
	uid        types.UID
	generation int64
	daemonSet  *appsv1.DaemonSet
	sampled    bool
	latest     corev1.ResourceList
	// facts are what the readers check against a node, computed once, on the first read.
	facts *facts
}

// facts are a Template's tolerations, requirements and requests, computed once.
type facts struct {
	once         sync.Once
	tolerations  []corev1.Toleration       // bounded: a pod's tolerations
	requirements []scheduling.Requirements // bounded: a pod's required node affinity terms
	requests     corev1.ResourceList
	dra          bool
}

func templateOf(_ types.NamespacedName, e Entry) Template {
	return Template{
		uid:        e.Object.UID,
		generation: e.Object.Generation,
		daemonSet:  e.Object,
		sampled:    e.Derived.Latest.Sampled(),
		latest:     e.Derived.Latest.Requests,
		facts:      &facts{},
	}
}

// Equal compares the DaemonSets' UIDs, whether each samples a pod and that pod's requests, then their templates: by
// generation, which the API server moves with the spec alone, or else semantically.
func (t Template) Equal(o Template) bool {
	if t.uid != o.uid || t.sampled != o.sampled || !resources.Resources(t.latest).Equal(resources.Resources(o.latest)) {
		return false
	}
	if t.daemonSet == o.daemonSet || t.generation != 0 && t.generation == o.generation {
		return true
	}
	return equality.Semantic.DeepEqual(t.daemonSet.Spec.Template.Spec, o.daemonSet.Spec.Template.Spec)
}

func (t Template) computed() *facts {
	t.facts.once.Do(func() {
		spec := &t.daemonSet.Spec.Template.Spec
		t.facts.tolerations = spec.Tolerations
		if t.sampled {
			t.facts.tolerations = append(append([]corev1.Toleration{}, spec.Tolerations...), controllerTolerations(spec.HostNetwork)...)
			t.facts.requests = t.latest
		} else {
			t.facts.requests = resources.RequestsForPods(daemonsetutils.PodForDaemonSet(t.daemonSet.DeepCopy()))
		}
		t.facts.requirements = Requirements(spec.NodeSelector, spec.Affinity)
		t.facts.dra = podutils.HasDRARequirements(&corev1.Pod{Spec: *spec})
	})
	return t.facts
}

// Requests are what one of the DaemonSet's pods requests, as resources.RequestsForPods counts it. They're shared:
// read-only.
func (t Template) Requests() corev1.ResourceList { return t.computed().requests }

// DRA returns whether the DaemonSet's pods have DRA requirements.
func (t Template) DRA() bool { return t.computed().dra }

// Schedules returns whether the DaemonSet's pods schedule to a node of taints and labels: whether they tolerate the
// taints, and one of their requirements is compatible with the labels, as the requirements of the labels would be. It
// allocates nothing: the requirements are the Template's, built once, and the labels are matched as they are.
func (t Template) Schedules(taints []corev1.Taint, labels map[string]string) bool {
	f := t.computed()
	if !ToleratesTaints(taints, f.tolerations) {
		return false
	}
	for _, r := range f.requirements {
		if LabelsCompatible(labels, r) {
			return true
		}
	}
	return false
}

// LabelsCompatible returns whether requirements are compatible with a node of labels, as
// scheduling.NewLabelRequirements(labels).Compatible(requirements) is nil, without building the labels' requirements:
// each requirement of a key the labels lack is NotIn or DoesNotExist, and each of a key they have allows its value.
func LabelsCompatible(labels map[string]string, requirements scheduling.Requirements) bool {
	for key, r := range requirements {
		value, ok := labels[key]
		if !ok {
			if op := r.Operator(); op != corev1.NodeSelectorOpNotIn && op != corev1.NodeSelectorOpDoesNotExist {
				return false
			}
			continue
		}
		if !r.Has(value) {
			return false
		}
	}
	return true
}

// controllerTolerations are the tolerations the DaemonSet controller adds to each pod it creates
// (k8s.io/kubernetes/pkg/controller/daemon/util.AddOrUpdateDaemonPodTolerations).
func controllerTolerations(hostNetwork bool) []corev1.Toleration {
	tolerations := []corev1.Toleration{
		{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
		{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
		{Key: corev1.TaintNodeDiskPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		{Key: corev1.TaintNodeMemoryPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		{Key: corev1.TaintNodePIDPressure, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	}
	if hostNetwork {
		tolerations = append(tolerations, corev1.Toleration{Key: corev1.TaintNodeNetworkUnavailable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule})
	}
	return tolerations
}

// ToleratesTaints returns whether tolerations tolerate taints, which a daemon pod's PreferNoSchedule effect never
// keeps it from, without building the error a pod's own toleration check reports.
func ToleratesTaints(taints []corev1.Taint, tolerations []corev1.Toleration) bool {
	for i := range taints {
		if taints[i].Effect == corev1.TaintEffectPreferNoSchedule {
			continue
		}
		tolerated := false
		for j := range tolerations {
			if tolerated = tolerations[j].ToleratesTaint(logging.NopLogger, &taints[i], true); tolerated {
				break
			}
		}
		if !tolerated {
			return false
		}
	}
	return true
}

// Requirements are a daemon pod's strict requirements for each of its required node affinity terms, which are ORed,
// each with its node selector, or its node selector alone without one. It reads the selector and affinity and never
// changes them.
func Requirements(nodeSelector map[string]string, affinity *corev1.Affinity) []scheduling.Requirements {
	var terms []corev1.NodeSelectorTerm
	if a := affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		terms = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	}
	if len(terms) == 0 {
		return []scheduling.Requirements{scheduling.NewLabelRequirements(nodeSelector)}
	}
	requirements := make([]scheduling.Requirements, len(terms))
	for i := range terms {
		requirements[i] = scheduling.NewLabelRequirements(nodeSelector)
		requirements[i].Add(scheduling.NewNodeSelectorRequirements(terms[i].MatchExpressions...).Values()...)
	}
	return requirements
}

// AllKey is the one key of the store of every DaemonSet's Template.
const AllKey = "daemonsets"

// AllDerived is every DaemonSet's Template.
type AllDerived struct {
	// Templates are every DaemonSet's Template, contributed by the DaemonSet store's Templates onto AllKey: nil without
	// a DaemonSet, and a new value on each change, never changed once stored.
	Templates *Templates
}

// Templates are every DaemonSet's Template, by its key.
type Templates struct {
	ByKey map[types.NamespacedName]Template // bounded: DaemonSets
}

// AllTile is the Tile of the entry of every DaemonSet's Template, compared by identity: a Templates is a new one on
// each change.
type AllTile struct{ Templates *Templates }

// Equal returns whether a and o hold the same Templates.
func (a AllTile) Equal(o AllTile) bool { return a.Templates == o.Templates }

// templateEntry is one DaemonSet's contribution to every DaemonSet's Templates: its Template under its key. A custom
// fold: no shared contribution folds many sources into one map.
type templateEntry struct {
	key      types.NamespacedName
	template Template
	ok       bool
}

// Update returns a new Templates with e in place of prev, nil once it holds none.
func (e templateEntry) Update(f *Templates, prev templateEntry) *Templates {
	var m map[types.NamespacedName]Template
	if f != nil {
		m = maps.Clone(f.ByKey)
	}
	if prev.ok {
		delete(m, prev.key)
	}
	if e.ok {
		if m == nil {
			m = map[types.NamespacedName]Template{}
		}
		m[e.key] = e.template
	}
	if len(m) == 0 {
		return nil
	}
	return &Templates{ByKey: m}
}

// Equal compares the key and the Template.
func (e templateEntry) Equal(o templateEntry) bool {
	return e.ok == o.ok && e.key == o.key && (!e.ok || e.template.Equal(o.template))
}

// Covers returns whether e is a DaemonSet's. Templates are never held.
func (e templateEntry) Covers(templateEntry) bool { return e.ok }
