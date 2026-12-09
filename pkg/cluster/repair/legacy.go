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

package repair

import (
	"context"
	"regexp"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// ReplacePolicy is a ReplaceNode RepairPolicy, the one action the legacy node repair controller takes.
type ReplacePolicy struct {
	cloudprovider.RepairPolicy
	ReasonRegex *regexp.Regexp
}

// Matches reports whether the node's condition for the policy's type has the policy's status and, for a policy with a
// ReasonRegex, a matching reason.
func (p ReplacePolicy) Matches(nodeCondition corev1.NodeCondition) bool {
	return nodeCondition.Status == p.ConditionStatus && (p.ReasonRegex == nil || p.ReasonRegex.MatchString(nodeCondition.Reason))
}

// LegacyEnabled returns whether the legacy node repair controller runs: with the NodeRepair feature gate,
// --legacy-node-repair, and a cloud provider with repair policies.
func LegacyEnabled(ctx context.Context, cloudProvider cloudprovider.CloudProvider) bool {
	return len(cloudProvider.RepairPolicies()) != 0 && options.FromContext(ctx).FeatureGates.NodeRepair && options.FromContext(ctx).LegacyNodeRepair
}

// LegacyNodeHealthPolicy returns the legacy node repair controller's idea of an unhealthy Node, which cluster state
// counts with cluster.WithLegacyNodeHealth, or nil when the controller doesn't run (LegacyEnabled).
func LegacyNodeHealthPolicy(ctx context.Context, cloudProvider cloudprovider.CloudProvider) func(*corev1.Node) bool {
	if !LegacyEnabled(ctx, cloudProvider) {
		return nil
	}
	return LegacyUnhealthy(ReplacePolicies(cloudProvider))
}

// ReplacePolicies returns the cloud provider's ReplaceNode policies.
func ReplacePolicies(cloudProvider cloudprovider.CloudProvider) []ReplacePolicy {
	var policies []ReplacePolicy
	for _, policy := range cloudProvider.RepairPolicies() {
		if policy.Action != cloudprovider.ReplaceNode {
			continue
		}
		policies = append(policies, ReplacePolicy{
			RepairPolicy: policy,
			ReasonRegex:  lo.Ternary(policy.ReasonRegex == "", nil, regexp.MustCompile(policy.ReasonRegex)),
		})
	}
	return policies
}

// LegacyUnhealthy returns whether one of the policies matches the Node's condition of the policy's type: the legacy
// node repair controller's idea of an unhealthy Node, which its node health counts count.
func LegacyUnhealthy(policies []ReplacePolicy) func(*corev1.Node) bool {
	return func(node *corev1.Node) bool {
		return lo.ContainsBy(policies, func(policy ReplacePolicy) bool {
			return policy.Matches(conditionOf(node, policy.ConditionType))
		})
	}
}

// conditionOf returns the Node's condition of the type, or the zero condition.
func conditionOf(n *corev1.Node, match corev1.NodeConditionType) corev1.NodeCondition {
	for _, condition := range n.Status.Conditions {
		if condition.Type == match {
			return condition
		}
	}
	return corev1.NodeCondition{}
}
