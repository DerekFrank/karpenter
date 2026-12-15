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
	"time"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// LimitUsage is what counts against a resource limit, a NodePool's or a CapacityQuota's, and a node's or a permit's
// contribution to it: a capacity and one resources.Node. It's its own contribution, so that what's permitted for a
// NodeClaim about to be created is permitted on it.
type LimitUsage struct {
	Resources corev1.ResourceList
}

// LimitUsageOf is a node's LimitUsage: its capacity, empty while a NodeClaim is in flight, and one resources.Node.
func LimitUsageOf(capacity corev1.ResourceList) LimitUsage {
	return LimitUsage{Resources: resources.WithNode(capacity)}
}

// NodeClaimLimitUsage is a NodeClaim's LimitUsage: its status.capacity and one resources.Node once it has a launched
// capacity, a resource besides resources.Node, and nothing before, nor once it's deleting (DeletingForLimits). So it
// contributes nothing until it counts what its permit stood in for, the most it could launch with and one
// resources.Node (nodepool.Usage.RequestPermit), whose permit it replaces once it does. A capacity of resources.Node
// alone, which no provider reports, reads as not launched.
func NodeClaimLimitUsage(nodeClaim *v1.NodeClaim) LimitUsage {
	if DeletingForLimits(nodeClaim) || !launchedCapacity(nodeClaim.Status.Capacity) {
		return LimitUsage{}
	}
	return LimitUsageOf(nodeClaim.Status.Capacity)
}

// NodeClaimStatusUsage is what a NodeClaim counts by its status.capacity alone, launched or not: its status.capacity,
// empty while it's in flight, and one resources.Node, and nothing once it's deleting (DeletingForLimits). It's what a
// NodePool's status.resources counts, and what a limit's permits count beyond, which NodeClaimLimitUsage, nothing until
// the NodeClaim has launched, isn't.
func NodeClaimStatusUsage(nodeClaim *v1.NodeClaim) LimitUsage {
	if DeletingForLimits(nodeClaim) {
		return LimitUsage{}
	}
	return LimitUsageOf(nodeClaim.Status.Capacity)
}

// Unlaunched returns whether a NodeClaim counts against limits by its permit alone: it hasn't launched a capacity
// (NodeClaimLimitUsage is nothing), and isn't deleting (DeletingForLimits), so it may yet launch.
func Unlaunched(nodeClaim *v1.NodeClaim) bool {
	return !DeletingForLimits(nodeClaim) && !launchedCapacity(nodeClaim.Status.Capacity)
}

// LaunchStart is when a NodeClaim's launch started, as the NodeClaim liveness controller measures its launch timeout
// from: its Launched condition's last transition, which the condition's initialization sets to the NodeClaim's
// creation, or its creation before the condition is set. A NodeClaim's limit permits last until LaunchStart plus the
// launch timeout, so a permit ends as the liveness controller gives up on the launch.
func LaunchStart(nodeClaim *v1.NodeClaim) time.Time {
	// It reads the conditions as they are, as the NodeClaim is the store's own, which StatusConditions may initialize.
	if launched, ok := lo.Find(nodeClaim.Status.Conditions, func(c status.Condition) bool { return c.Type == v1.ConditionTypeLaunched }); ok {
		return launched.LastTransitionTime.Time
	}
	return nodeClaim.CreationTimestamp.Time
}

// MaxCapacity is the most a NodeClaim with these instance type options could count against a limit once it launches,
// the value of its limit permits: the largest capacity of each resource among them, and one resources.Node.
func MaxCapacity(instanceTypes []*cloudprovider.InstanceType) corev1.ResourceList {
	return lo.Assign(resources.MaxResources(lo.Map(instanceTypes, func(it *cloudprovider.InstanceType, _ int) corev1.ResourceList { return it.Capacity })...),
		corev1.ResourceList{resources.Node: resource.MustParse("1")})
}

// launchedCapacity returns whether capacity has a resource besides resources.Node.
func launchedCapacity(capacity corev1.ResourceList) bool {
	for name := range capacity {
		if name != resources.Node {
			return true
		}
	}
	return false
}

// Update returns f with u's resources in place of prev's.
func (u LimitUsage) Update(f LimitUsage, prev LimitUsage) LimitUsage {
	return LimitUsage{Resources: state.Resources(u.Resources).Update(f.Resources, state.Resources(prev.Resources))}
}

// Equal returns whether u and o hold equal quantities of the same resources.
func (u LimitUsage) Equal(o LimitUsage) bool {
	return state.Resources(u.Resources).Equal(state.Resources(o.Resources))
}
