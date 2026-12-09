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

package node

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	labelsel "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// DaemonOverhead is what the DaemonSets that schedule to a Node, by its own labels and taints, request of it, each
// DaemonSet counted by its Template's requests, as resources.RequestsForPods counts their pods. Its lists are shared:
// read-only. A Node no DaemonSet schedules to holds none: nil.
type DaemonOverhead struct {
	// Requests are every such DaemonSet's.
	Requests corev1.ResourceList
	// WithoutDRA are those of the DaemonSets without DRA requirements, which a scheduler that ignores DRA requests counts.
	WithoutDRA corev1.ResourceList
}

// Equal compares the overheads by quantity, so that a recompute that leaves a Node's overhead as it was writes neither
// the Node's entry nor, through the join, its NodeClaim's.
func (o *DaemonOverhead) Equal(p *DaemonOverhead) bool {
	if o == nil || p == nil {
		return o == p
	}
	return resources.Resources(o.Requests).Equal(resources.Resources(p.Requests)) &&
		resources.Resources(o.WithoutDRA).Equal(resources.Resources(p.WithoutDRA))
}

// noPods is the overhead of no DaemonSet: a count of zero pods. It's shared: read-only.
var noPods = corev1.ResourceList{corev1.ResourcePods: *resource.NewQuantity(0, resource.DecimalExponent)}

// For returns the overhead a scheduler counts, without the DaemonSets with DRA requirements if it ignores DRA requests,
// with the count of pods, zero for none, as resources.RequestsForPods counts them. A nil overhead is that of no
// DaemonSet.
func (o *DaemonOverhead) For(ignoreDRA bool) corev1.ResourceList {
	var list corev1.ResourceList
	if o != nil {
		list = o.Requests
		if ignoreDRA {
			list = o.WithoutDRA
		}
	}
	if _, ok := list[corev1.ResourcePods]; !ok {
		return noPods
	}
	return list
}

// daemonRequests is one DaemonSet's contribution to the overhead of each Node it schedules to: its Template's requests,
// and whether its pods have DRA requirements, which keeps them out of WithoutDRA. Each list sums through
// resources.Resources, into a new overhead on each Update, nil once no DaemonSet contributes.
type daemonRequests struct {
	requests corev1.ResourceList
	dra      bool
}

// Update returns a new overhead with d in place of prev, nil once it holds nothing.
func (d daemonRequests) Update(f *DaemonOverhead, prev daemonRequests) *DaemonOverhead {
	var o DaemonOverhead
	if f != nil {
		o = *f
	}
	o.Requests = resources.Resources(d.requests).UpdateList(o.Requests, resources.Resources(prev.requests))
	o.WithoutDRA = resources.Resources(d.withoutDRA()).UpdateList(o.WithoutDRA, resources.Resources(prev.withoutDRA()))
	if o.Requests == nil && o.WithoutDRA == nil {
		return nil
	}
	return &o
}

// withoutDRA is what d contributes to WithoutDRA: its requests, unless its pods have DRA requirements.
func (d daemonRequests) withoutDRA() corev1.ResourceList {
	if d.dra {
		return nil
	}
	return d.requests
}

// Equal compares the requests by quantity, and whether the pods have DRA requirements.
func (d daemonRequests) Equal(o daemonRequests) bool {
	return d.dra == o.dra && resources.Resources(d.requests).Equal(resources.Resources(o.requests))
}

// Covers returns whether d requests anything. A DaemonOverhead is never held.
func (d daemonRequests) Covers(daemonRequests) bool { return len(d.requests) != 0 }

// daemonRequestsOf is a DaemonSet's contribution to each Node it schedules to.
func daemonRequestsOf(_ types.NamespacedName, t daemonset.Template) daemonRequests {
	return daemonRequests{requests: t.Requests(), dra: t.DRA()}
}

// taint is what a toleration matches of a Node's taint.
type taint struct {
	key, value string
	effect     corev1.TaintEffect
}

// taintsOf are a Node's taints that keep a pod that doesn't tolerate them off it, as ToleratesTaints reads them:
// PreferNoSchedule never does.
func taintsOf(_ string, e Entry) []taint {
	var taints []taint
	for _, t := range e.Object.Spec.Taints {
		if t.Effect != corev1.TaintEffectPreferNoSchedule {
			taints = append(taints, taint{key: t.Key, value: t.Value, effect: t.Effect})
		}
	}
	return taints
}

// scheduleFilter is a DaemonSet's post-filter of the Nodes its label selectors find: whether its pods schedule to a
// Node, by its taints and labels, as Template.Schedules decides. It registers every Term of the taint index, as a
// DaemonSet may not tolerate a taint it can't name.
type scheduleFilter struct {
	template daemonset.Template
	taints   *state.Index[string, *corev1.Node, Derived, taint]
}

func (f scheduleFilter) Matches(_ string, e Entry) bool {
	return f.template.Schedules(e.Object.Spec.Taints, e.Object.Labels)
}

func (f scheduleFilter) Terms() []state.Term { return []state.Term{state.AnyTerm(f.taints)} }

// Equal compares what Matches reads of the Template: whether it schedules to the same Nodes.
func (f scheduleFilter) Equal(o scheduleFilter) bool {
	return f.taints == o.taints && f.template.SchedulesLike(o.template)
}

// labelSelectorsOf returns a label selector for each of requirements, ORed, that matches every Node of labels the
// requirements are compatible with: each key's In values, Exists, NotIn values or DoesNotExist, without a Gt's or Lt's
// bounds, which the filter applies.
func labelSelectorsOf(requirements []scheduling.Requirements) []labelsel.Selector {
	selectors := make([]labelsel.Selector, 0, len(requirements))
	for _, rs := range requirements {
		s := labelsel.NewSelector()
		for key, r := range rs {
			var op selection.Operator
			var values []string
			switch r.Operator() {
			case corev1.NodeSelectorOpIn:
				op, values = selection.In, r.Values()
			case corev1.NodeSelectorOpNotIn:
				op, values = selection.NotIn, r.Values()
			case corev1.NodeSelectorOpDoesNotExist:
				op = selection.DoesNotExist
			default:
				op = selection.Exists
			}
			req, err := labelsel.NewRequirement(key, op, values)
			if err != nil {
				// A key or value no label holds: the filter, which reads the requirement itself, decides.
				continue
			}
			s = s.Add(*req)
		}
		selectors = append(selectors, s)
	}
	return selectors
}

// byLabels and byTaints index the Nodes by their labels and their taints, which a DaemonSet's selector resolves through.
var (
	byLabels = state.LabelIndexOn[string, *corev1.Node, Derived]()
	byTaints = state.IndexOn(taintsOf)
)

// daemonOverhead derives each Node's DaemonOverhead from the DaemonSets that schedule to it: each DaemonSet's
// Template contributes its requests to the Nodes its selector resolves to, by their labels and taints. A Template change
// recomputes only the Nodes it scheduled to or schedules to now; a Node's relabel or retaint re-checks that Node alone
// against the DaemonSets whose selectors reference what it changed; a DaemonSet's status change, or a pod binding to a
// Node, recomputes nothing.
func daemonOverhead(daemonSets daemonset.Reader) *state.DerivedField[types.NamespacedName, string, *corev1.Node, Derived, daemonRequests] {
	return state.DerivedFieldOf[string, *corev1.Node](daemonset.Templates.In(daemonSets),
		func(_ types.NamespacedName, t daemonset.Template) state.GenericSelector[string] {
			return state.MatchingLabels(byLabels, scheduleFilter{template: t, taints: byTaints}, labelSelectorsOf(t.Requirements())...)
		},

		daemonRequestsOf,
		func(f *Derived) **DaemonOverhead { return &f.DaemonOverhead })
}
