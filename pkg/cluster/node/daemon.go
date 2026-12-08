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
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// DaemonOverhead is what the DaemonSets that schedule to a Node, by its own labels and taints, request of it, each
// DaemonSet counted by its Template's requests, as resources.RequestsForPods counts their pods. Its lists are shared:
// read-only.
type DaemonOverhead struct {
	// Requests are every such DaemonSet's.
	Requests corev1.ResourceList
	// WithoutDRA are those of the DaemonSets without DRA requirements, which a scheduler that ignores DRA requests counts.
	// It's Requests itself when none has any.
	WithoutDRA corev1.ResourceList
}

// Equal compares the overheads by quantity, so that a recompute that leaves a Node's overhead as it was, such as a
// DaemonSet's Template change that doesn't schedule to the Node, writes neither the Node's entry nor, through the join,
// its NodeClaim's.
func (o *DaemonOverhead) Equal(p *DaemonOverhead) bool {
	if o == nil || p == nil {
		return o == p
	}
	return resources.Resources(o.Requests).Equal(resources.Resources(p.Requests)) &&
		resources.Resources(o.WithoutDRA).Equal(resources.Resources(p.WithoutDRA))
}

// For returns the overhead a scheduler counts, without the DaemonSets with DRA requirements if it ignores DRA requests.
func (o *DaemonOverhead) For(ignoreDRA bool) corev1.ResourceList {
	if ignoreDRA {
		return o.WithoutDRA
	}
	return o.Requests
}

// daemonTile is the tile of a Node its daemon overhead reads: its labels and taints, the store's own, read-only. Its
// status, which changes on every heartbeat, and its usage, which changes on every pod bind, aren't part of it.
type daemonTile struct {
	labels map[string]string
	taints []corev1.Taint
}

func daemonTileOf(_ string, e Entry) daemonTile {
	return daemonTile{labels: e.Object.Labels, taints: e.Object.Spec.Taints}
}

// Equal compares the labels, and the taints by what a toleration matches: key, value and effect.
func (t daemonTile) Equal(o daemonTile) bool {
	return maps.Equal(t.labels, o.labels) && slices.EqualFunc(t.taints, o.taints, func(a, b corev1.Taint) bool {
		return a.Key == b.Key && a.Value == b.Value && a.Effect == b.Effect
	})
}

// DeriveDaemonOverhead derives each Node's DaemonOverhead from its labels and taints and every DaemonSet's Template,
// read through daemonSets.All, so that a DaemonSet added, removed or whose Template changes recomputes every Node, and a
// DaemonSet's status change or a pod binding to a Node recomputes none.
func (n *Store) DeriveDaemonOverhead(daemonSets *daemonset.Store) {
	n.deriveDaemonOverhead(daemonSets, daemonOverheadOf)
}

// daemonOverheadFunc computes a Node's overhead from its taints, its labels and every DaemonSet's Template.
type daemonOverheadFunc func(taints []corev1.Taint, labels map[string]string, templates []daemonset.Template) *DaemonOverhead

// deriveDaemonOverhead derives each Node's DaemonOverhead with overheadOf, which a spec wraps to count recomputes.
func (n *Store) deriveDaemonOverhead(daemonSets *daemonset.Store, overheadOf daemonOverheadFunc) {
	all := daemonSets.All()
	state.DeriveFrom(state.TileOf(n.store.Reader, daemonTileOf), n.store,
		func(name string, _ daemonTile) string { return name },
		func(_ string, m state.Mosaic[string, daemonTile]) state.Value[*DaemonOverhead] {
			t := m.Source()
			var templates []daemonset.Template
			for _, a := range all.In(m) {
				if a.Templates != nil {
					templates = slices.AppendSeq(templates, maps.Values(a.Templates.ByKey))
				}
			}
			return state.Value[*DaemonOverhead]{V: overheadOf(t.taints, t.labels, templates)}
		},
		func(f *Derived) **DaemonOverhead { return &f.DaemonOverhead },
		state.With(func(string, daemonTile) []string { return []string{daemonset.AllKey} }, all))
}

// daemonOverheadOf is the overhead of the templates that schedule to a node of taints and of the requirements of its
// labels.
func daemonOverheadOf(taints []corev1.Taint, labels map[string]string, templates []daemonset.Template) *DaemonOverhead {
	var all, withoutDRA []corev1.ResourceList
	dra := false
	for _, t := range templates {
		if !t.Schedules(taints, labels) {
			continue
		}
		all = append(all, t.Requests())
		if t.DRA() {
			dra = true
			continue
		}
		withoutDRA = append(withoutDRA, t.Requests())
	}
	o := &DaemonOverhead{Requests: podsOverhead(all)}
	o.WithoutDRA = o.Requests
	if dra {
		o.WithoutDRA = podsOverhead(withoutDRA)
	}
	return o
}

// podsOverhead sums lists, each one pod's requests, as resources.RequestsForPods sums the pods': with the count of
// pods, zero for none.
func podsOverhead(lists []corev1.ResourceList) corev1.ResourceList {
	sum := resources.Merge(lists...)
	if _, ok := sum[corev1.ResourcePods]; !ok {
		sum[corev1.ResourcePods] = *resource.NewQuantity(0, resource.DecimalExponent)
	}
	return sum
}
