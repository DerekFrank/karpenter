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

package pdb

import (
	"github.com/samber/lo"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterpdb "sigs.k8s.io/karpenter/pkg/cluster/pdb"
	"sigs.k8s.io/karpenter/pkg/events"
	podutil "sigs.k8s.io/karpenter/pkg/utils/pod"
)

type evictionBlocker int

const (
	zeroDisruptions evictionBlocker = iota
	fullyBlockingPDBs
)

// Limits is used to evaluate if evicting a list of pods is possible: the PodDisruptionBudgets' budgets, by namespace.
type Limits struct {
	byNamespace map[string][]*clusterpdb.Budget
}

// NewLimits returns the limits of every PodDisruptionBudget pdbs holds, each budget parsed once per version of its PDB
// by the store. It fails if a PDB's selector doesn't parse.
func NewLimits(pdbs clusterpdb.Reader) (Limits, error) {
	l := Limits{byNamespace: map[string][]*clusterpdb.Budget{}}
	for key, e := range pdbs.List(client.UnsafeDisableDeepCopy) {
		budget := e.Derived.Budget
		// A PDB whose budget the store hasn't derived yet parses its own.
		if budget == nil {
			budget = clusterpdb.BudgetOf(key, e.Object)
		}
		if budget.Err != nil {
			return Limits{}, budget.Err
		}
		l.byNamespace[key.Namespace] = append(l.byNamespace[key.Namespace], budget)
	}
	return l, nil
}

// CanEvictPods returns true if every pod in the list is evictable. They may not all be evictable simultaneously, but
// for every PDB that controls the pods at least one pod can be evicted.
func (l Limits) CanEvictPods(pods []*v1.Pod, clk clock.Clock, recorder events.Recorder) ([]client.ObjectKey, bool) {
	for _, pod := range pods {
		pdbs, evictable := l.isEvictable(pod, clk, recorder, zeroDisruptions)

		if !evictable {
			return pdbs, false
		}
	}
	return []client.ObjectKey{}, true
}

// isFullyBlocked returns true if the given pod is fully blocked by a PDB.
func (l Limits) isFullyBlocked(pod *v1.Pod, clk clock.Clock, recorder events.Recorder) ([]client.ObjectKey, bool) {
	pdbs, evictable := l.isEvictable(pod, clk, recorder, fullyBlockingPDBs)

	if !evictable {
		return pdbs, true
	}
	return []client.ObjectKey{}, false
}

func (l Limits) isEvictable(pod *v1.Pod, clk clock.Clock, recorder events.Recorder, evictionBlocker evictionBlocker) ([]client.ObjectKey, bool) {
	// If the pod isn't eligible for being evicted, then the predicate doesn't matter
	// This is due to the fact that we won't call the eviction API on these pods when we are disrupting the node
	if !podutil.IsEvictable(pod, clk, recorder) {
		return []client.ObjectKey{}, true
	}

	matchingPDBs := lo.Filter(l.byNamespace[pod.Namespace], func(pdb *clusterpdb.Budget, _ int) bool {
		return pdb.Selector.Matches(labels.Set(pod.Labels))
	})

	// Regardless of whether the PDBs allow disruptions, Kubernetes doesn't support multiple PDBs on a single pod:
	// https://github.com/kubernetes/kubernetes/blob/84cacae7046df93c1f6f8ea97c912d948e1ad06a/pkg/registry/core/pod/storage/eviction.go#L226
	if len(matchingPDBs) > 1 {
		return lo.Map(matchingPDBs, func(pdb *clusterpdb.Budget, _ int) client.ObjectKey {
			return pdb.Key
		}), false
	}

	for _, pdb := range matchingPDBs {
		// if the PDB policy is set to allow evicting unhealthy pods, then it won't stop us from
		// evicting unhealthy pods
		if pdb.AlwaysEvictUnhealthy {
			for _, c := range pod.Status.Conditions {
				if c.Type == v1.PodReady && c.Status == v1.ConditionFalse {
					return []client.ObjectKey{}, true
				}
			}
		}

		switch evictionBlocker {
		case zeroDisruptions:
			if pdb.DisruptionsAllowed == 0 {
				return []client.ObjectKey{pdb.Key}, false
			}
		case fullyBlockingPDBs:
			if pdb.FullyBlocking {
				return []client.ObjectKey{pdb.Key}, false
			}
		}
	}
	return []client.ObjectKey{}, true
}

// IsCurrentlyReschedulable checks if a Karpenter should consider this pod when re-scheduling to new capacity by ensuring that the pod:
// - Is reschedulable as per the checks in IsReschedulable(...)
// - Does not have an active "karpenter.sh/do-not-disrupt" annotation (https://karpenter.sh/docs/concepts/disruption/#pod-level-controls)
// - Does not have fully blocking PDBs which would prevent the pod from being evicted
// The way this is different from IsReschedulable is that this also considers non-permanent conditions which prevent a pod from being rescheduled
// to a different node like the "do-not-disrupt" annotation or fully blocking PDBs.
func (l Limits) IsCurrentlyReschedulable(pod *v1.Pod, clk clock.Clock, recorder events.Recorder) bool {
	// Don't provision capacity for pods which will not get evicted due to fully blocking PDBs.
	// Since Karpenter doesn't know when these pods will be successfully evicted, spinning up capacity until these pods are evicted is wasteful.
	_, isFullyBlocked := l.isFullyBlocked(pod, clk, recorder)

	return podutil.IsReschedulable(pod) &&
		podutil.IsDisruptable(pod, clk, recorder) &&
		!isFullyBlocked
}
