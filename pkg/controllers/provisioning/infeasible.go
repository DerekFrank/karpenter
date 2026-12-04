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

package provisioning

import (
	"context"
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	scheduler "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// InfeasiblePods returns the failed pods selected by include that no NodePool can ever launch a node for.
//
// It solves the failed pods again with scheduler.AssumeAvailable: every Compatible offering is Available, NodePool
// limits are ignored, and there are no existing nodes. The pods are copied without topology spread, pod affinity or
// labels, so neither they nor existing pods' anti-affinity can constrain them. Whatever still fails can't launch until
// a NodePool, NodeClass or the pod changes. Pods of the same buffer share a template, so only one per buffer is solved.
//
// Pods are never reported when the answer could be wrong: when some NodePool isn't Ready or its instance types
// couldn't be resolved, and for pods with DRA claims, whose claims may not be resolvable yet.
func (p *Provisioner) InfeasiblePods(ctx context.Context, podErrors map[*corev1.Pod]error, include func(*corev1.Pod) bool) sets.Set[types.UID] {
	out := sets.New[types.UID]()
	failed := lo.Filter(lo.Keys(podErrors), func(pod *corev1.Pod, _ int) bool {
		return include(pod) && !podutils.HasDRARequirements(pod)
	})
	if len(failed) == 0 {
		return out
	}
	nodePools, err := nodepoolutils.ListManaged(ctx, p.kubeClient, p.cloudProvider)
	if err != nil {
		log.FromContext(ctx).Error(err, "listing nodepools for infeasibility check")
		return out
	}
	if lo.SomeBy(nodePools, func(np *v1.NodePool) bool {
		return !nodepoolutils.IsStatic(np) && np.DeletionTimestamp.IsZero() && !np.StatusConditions().IsTrue(status.ConditionReady)
	}) {
		return out
	}

	// One representative per buffer (or per pod, for pods that aren't virtual pods).
	groups := lo.GroupBy(failed, func(pod *corev1.Pod) string {
		return lo.CoalesceOrEmpty(bufferKeyOf(pod), string(pod.UID))
	})
	keyOf := map[types.UID]string{}
	reps := lo.MapToSlice(groups, func(key string, pods []*corev1.Pod) *corev1.Pod {
		rep := pods[0].DeepCopy()
		rep.Labels = nil
		rep.Spec.TopologySpreadConstraints = nil
		if rep.Spec.Affinity != nil {
			rep.Spec.Affinity.PodAffinity = nil
			rep.Spec.Affinity.PodAntiAffinity = nil
		}
		keyOf[rep.UID] = key
		return rep
	})

	// A separate controller name keeps this simulation from resetting the provisioner's scheduling metrics.
	ctx = injection.WithControllerName(ctx, "provisioner.infeasibility")
	s, err := p.NewScheduler(ctx, reps, nil, nil, scheduler.AssumeAvailable)
	if err != nil {
		log.FromContext(ctx).Error(err, "creating scheduler for infeasibility check")
		return out
	}
	if s.HasUnresolvedNodePools() {
		return out
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// A timeout leaves the remaining pods without an error, so they are never reported. That's the safe direction.
	results, _ := s.Solve(timeoutCtx, reps)
	for rep := range results.PodErrors {
		for _, pod := range groups[keyOf[rep.UID]] {
			out.Insert(pod.UID)
		}
	}
	return out
}
