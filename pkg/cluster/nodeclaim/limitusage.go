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

package nodeclaim

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// LimitUsage is what counts against a resource limit, a NodePool's or a CapacityQuota's, and a node's or a hold's
// contribution to it: a capacity and one resources.Node. It's its own contribution, so that what's held for a NodeClaim
// about to be created is held on it.
type LimitUsage struct {
	Resources corev1.ResourceList // bounded: resource names
}

// LimitUsageOf is a node's LimitUsage: its capacity, empty while a NodeClaim is in flight, and one resources.Node.
func LimitUsageOf(capacity corev1.ResourceList) LimitUsage {
	return LimitUsage{Resources: resources.WithNode(capacity)}
}

// NodeClaimLimitUsage is a NodeClaim's LimitUsage: its status.capacity and one resources.Node, and nothing once it's
// deleting (DeletingForLimits).
func NodeClaimLimitUsage(nodeClaim *v1.NodeClaim) LimitUsage {
	if DeletingForLimits(nodeClaim) {
		return LimitUsage{}
	}
	return LimitUsageOf(nodeClaim.Status.Capacity)
}

// Update returns f with u's resources in place of prev's.
func (u LimitUsage) Update(f LimitUsage, prev LimitUsage) LimitUsage {
	return LimitUsage{Resources: state.Resources(u.Resources).Update(f.Resources, state.Resources(prev.Resources))}
}

// Equal returns whether u and o hold equal quantities of the same resources.
func (u LimitUsage) Equal(o LimitUsage) bool {
	return state.Resources(u.Resources).Equal(state.Resources(o.Resources))
}

// Covers returns whether a NodeClaim's own usage counts what was held for it, the most it could launch with: once it
// counts a launched capacity, a resource besides its one resources.Node, or nothing at all, as a NodeClaim that's
// deleting does, which never will. Until then what's held counts in its place. A capacity of resources.Node alone,
// which no provider reports, reads as uncounted.
func (u LimitUsage) Covers(LimitUsage) bool {
	_, node := u.Resources[resources.Node]
	n := len(u.Resources)
	if node {
		n--
	}
	return len(u.Resources) == 0 || n > 0
}
