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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Latest is a DaemonSet's newest pod, a sample of what its pods request with the mutations a webhook makes to them
// (#169), and how many pods the DaemonSet controls.
//
// It depends on history, so it breaks the recount law, by which a field is the fold of its current sources: a pod newer
// than Latest, by creation time and then key, replaces it; a change of an older pod, or its deletion, leaves it as it
// is; and the latest pod's deletion keeps it as the sample until a newer pod arrives. Only N is a fold of the current
// pods, and at N = 0 Latest clears. Each Update is O(1): it replaces the struct, and never copies the requests.
//
// +state:equal
type Latest struct {
	// Pod is the sampled pod's key, the zero key without one.
	Pod types.NamespacedName
	// CreatedAt is the sampled pod's creation time.
	CreatedAt time.Time
	// Requests are the sampled pod's requests, as resources.RequestsForPods counts them. They're shared: read-only.
	Requests corev1.ResourceList // bounded: resource names
	// N is how many pods the DaemonSet controls.
	N int
}

// Sampled returns whether Latest holds a pod.
func (l Latest) Sampled() bool { return l.Pod != types.NamespacedName{} }

// latestContribution is one pod's contribution to its DaemonSet's Latest: its key, creation time and requests. The
// zero latestContribution is no pod.
type latestContribution struct {
	pod       types.NamespacedName
	createdAt time.Time
	requests  corev1.ResourceList
}

func latestOf(k types.NamespacedName, o state.Object[*corev1.Pod]) latestContribution {
	return latestContribution{pod: k, createdAt: o.Object.CreationTimestamp.Time, requests: resources.RequestsForPods(o.Object)}
}

// present returns whether c is a pod's.
func (c latestContribution) present() bool { return c.pod != types.NamespacedName{} }

// newerThan returns whether c's pod is at least as new as l's sample, by creation time and then key, so that a change
// of the sampled pod itself replaces it.
func (c latestContribution) newerThan(l Latest) bool {
	if !c.createdAt.Equal(l.CreatedAt) {
		return c.createdAt.After(l.CreatedAt)
	}
	if c.pod.Namespace != l.Pod.Namespace {
		return c.pod.Namespace > l.Pod.Namespace
	}
	return c.pod.Name >= l.Pod.Name
}

// Update returns l with c in place of prev: N counts c in place of prev, and c's pod replaces the sample if it's at
// least as new. A Latest of no pods is the zero Latest.
func (c latestContribution) Update(l Latest, prev latestContribution) Latest {
	if c.present() {
		l.N++
	}
	if prev.present() {
		l.N--
	}
	if l.N <= 0 {
		return Latest{}
	}
	if c.present() && (!l.Sampled() || c.newerThan(l)) {
		l.Pod, l.CreatedAt, l.Requests = c.pod, c.createdAt, c.requests
	}
	return l
}

// Equal compares the pod, its creation time and its requests, so a status change of a pod costs a comparison.
func (c latestContribution) Equal(o latestContribution) bool {
	return c.pod == o.pod && c.createdAt.Equal(o.createdAt) && resources.Resources(c.requests).Equal(resources.Resources(o.requests))
}

// Covers returns whether c is a pod's. Latest is never held.
func (c latestContribution) Covers(latestContribution) bool { return c.present() }
