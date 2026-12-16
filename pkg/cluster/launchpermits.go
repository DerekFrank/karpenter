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

package cluster

import (
	"sync"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// LaunchPermits is the handle of the permits against the NodePools' and CapacityQuotas' limits for NodeClaims that
// haven't launched, for the provisioner, their one writer: Usage and Quotas request them for NodeClaims about to be
// created, and Hold holds them for a NodeClaim that exists until the NodeClaim lifecycle gives up on its launch, its
// nodeclaim.LaunchStart plus the launch timeout. Permits live in memory, so a restart loses them; State.LaunchPermits
// makes the startup gate hold every controller until it has held them again for every NodeClaim that hasn't launched.
type LaunchPermits struct {
	// Usage is the handle of the permits against the NodePools' resource limits.
	Usage *nodepool.Usage
	// Quotas is the handle of the permits against the CapacityQuotas' limits.
	Quotas *capacityquota.Usage

	nodeClaims    nodeclaim.Reader
	nodePools     nodepool.Reader
	instanceTypes *instancetype.Stores
	// quotas is the CapacityQuota feature gate, without which no NodeClaim is permitted against a quota.
	quotas        bool
	launchTimeout func() time.Duration
	// held is whether the startup pass held the permits of the NodeClaims the stores held as the state hydrated.
	held sync.Once
}

// LaunchPermits returns the handle of the limit permits of the NodeClaims that haven't launched, each lasting
// launchTimeout, the NodeClaim lifecycle's launch timeout, read at each use, which the controllers' wiring passes, and
// makes the startup gate wait, once every store and hydrator before it is hydrated, for a pass that holds a permit for
// every NodeClaim the stores hold that hasn't launched and isn't deleting (Hold): the stores hold none of the permits
// the replica before this one issued. The gate opens only after the pass, so no limit check, the provisioner's or a
// disruption simulation's, reads the NodePools' Usage or the CapacityQuotas' Used before it. Call it once, before the
// manager starts.
func (s State) LaunchPermits(launchTimeout func() time.Duration) *LaunchPermits {
	l := &LaunchPermits{
		Usage:         nodepool.NewUsage(s.clock, s.NodePoolWriters.Usage, launchTimeout),
		Quotas:        capacityquota.NewUsage(s.clock, s.CapacityQuotas.Reader, s.CapacityQuotaWriters.Used, launchTimeout),
		nodeClaims:    s.NodeClaims.Reader,
		nodePools:     s.NodePools.Reader,
		instanceTypes: s.InstanceTypes,
		quotas:        s.capacityQuotas,
		launchTimeout: launchTimeout,
	}
	// The gate calls a hook only once every check that joined before it is hydrated, and this joins after every store
	// and hydrator New awaits.
	s.gate.Await("LaunchPermits", func() string {
		l.held.Do(l.holdAll)
		return ""
	})
	return l
}

// holdAll holds the permits of every NodeClaim the stores hold that hasn't launched, each of the most it could launch
// with: the largest of each resource, and one resources.Node, among the instance types of its NodePool its requirements
// allow, as the provisioner requests it of the instance types it chose, which its requirements name.
func (l *LaunchPermits) holdAll() {
	types := map[string]cloudprovider.InstanceTypes{}
	for _, e := range l.nodeClaims.List() {
		nodeClaim := e.Object
		if !nodeclaim.Unlaunched(nodeClaim) {
			continue
		}
		name := nodeClaim.Labels[v1.NodePoolLabelKey]
		np, ok := l.nodePools.Get(name)
		if !ok {
			continue
		}
		its, ok := types[name]
		if !ok {
			// A NodePool whose instance types don't reflect its NodeClass's current spec, such as one the offering source
			// failed to resolve, has none, so its NodeClaim is permitted its one resources.Node.
			var r instancetype.Readiness
			if its, r = instancetype.NodePool(l.instanceTypes, np.Object); r != instancetype.Current {
				its = nil
			}
			types[name] = its
		}
		requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
		its = lo.Filter(its, func(it *cloudprovider.InstanceType, _ int) bool {
			return it.Requirements.Intersects(requirements) == nil
		})
		launches := capacityquota.LaunchRequirements(requirements, its)
		if len(launches) == 0 {
			launches = []scheduling.Requirements{requirements}
		}
		l.hold(nodeClaim, np.Object, nodeclaim.MaxCapacity(its), launches)
	}
}

// Hold holds the limit permits of nodeClaim, a NodeClaim the provisioner just created, until the NodeClaim lifecycle
// gives up on its launch: its nodeclaim.LaunchStart, its creation as the API server recorded it, plus the launch
// timeout. Each is of value, the most it could launch with, against its NodePool with resource limits, unless it's
// static, and with the CapacityQuota feature gate against every quota a NodeClaim launched with any of requirements may
// match, as the provisioner requested them, without the limits' admit: the NodeClaim exists, so it counts. Each replaces
// the permit the provisioner requested, moving only its deadline, so the permit ends exactly as the launch times out. It
// holds nothing for a NodeClaim that has launched or is deleting (nodeclaim.Unlaunched).
func (l *LaunchPermits) Hold(nodeClaim *v1.NodeClaim, value corev1.ResourceList, requirements []scheduling.Requirements) {
	if !nodeclaim.Unlaunched(nodeClaim) {
		return
	}
	if np, ok := l.nodePools.Get(nodeClaim.Labels[v1.NodePoolLabelKey]); ok {
		l.hold(nodeClaim, np.Object, value, requirements)
	}
}

// hold holds nodeClaim's limit permits of value against nodePool, its NodePool, and the quotas requirements may match,
// as Hold does.
func (l *LaunchPermits) hold(nodeClaim *v1.NodeClaim, nodePool *v1.NodePool, value corev1.ResourceList, requirements []scheduling.Requirements) {
	until := nodeclaim.LaunchStart(nodeClaim).Add(l.launchTimeout())
	// Each permit is left to its deadline, or to the NodeClaim's launched capacity, which replaces it.
	if nodePool.Spec.Replicas == nil && len(nodePool.Spec.Limits) > 0 {
		l.Usage.Hold(nodeClaim.Name, nodePool.Name, value, until)
	}
	if l.quotas {
		l.Quotas.Hold(nodeClaim.Name, requirements, value, until)
	}
}
