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
	"errors"
	"fmt"

	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	scheduler "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// ErrCapacityQuotasNotSynced is the refusal of a permit requested before the CapacityQuota store has synced, or
// against a quota that isn't enforced as it admits, which a caller retries rather than treating as a limit the
// NodeClaim doesn't fit.
var ErrCapacityQuotasNotSynced = errors.New("waiting for capacityquotas to sync")

// RequestLimitPermits names each NodeClaim, requests its permits against its NodePool's resource limits and, with the
// CapacityQuota feature gate, against every CapacityQuota it may match, and adds the permits to the NodeClaim, so that
// creating it or dropping it ends them. replacing names NodeClaims that count now and stop counting before these
// launch, such as the candidates a disruption command replaces, so what they count is credited. If any NodeClaim
// doesn't fit, it surrenders the permits it was issued for all of them and returns an error.
func (p *Provisioner) RequestLimitPermits(ctx context.Context, nodeClaims []*scheduler.NodeClaim, replacing []string) error {
	var issued scheduler.Permits
	var marked []*scheduler.NodeClaim
	for _, n := range nodeClaims {
		if n.LimitsPermitted {
			continue
		}
		// The NodeClaim is named before any permit is requested for it, so that its permits name the NodeClaim.
		n.EnsureName()
		var permits scheduler.Permits
		nodePool, err := p.nodePool(n.NodePoolName)
		if err == nil {
			permits, err = p.requestLimitPermits(ctx, nodePool, n, replacing)
		}
		if err != nil {
			// Surrender only what this call was issued; a NodeClaim's other permits stay with its caller, who
			// surrenders them when it drops the NodeClaim.
			issued.Surrender()
			for _, m := range marked {
				m.LimitsPermitted = false
			}
			return err
		}
		n.LimitsPermitted = true
		marked = append(marked, n)
		for _, r := range permits {
			n.AddPermit(r)
		}
		issued = append(issued, permits...)
	}
	return nil
}

// requestLimitPermits requests n's permit against nodePool's resource limits, then against the CapacityQuotas it may
// match, of the most n could launch with, and returns the permits. The NodePool and each quota admit under their own
// store's lock, one at a time in that order, so a NodeClaim that fits its NodePool but not a quota surrenders what it
// was issued. Meanwhile another caller can be refused by a permit that is about to be surrendered; that caller retries
// on its next round, so the limits are never exceeded, though a NodeClaim near several limits can wait a round.
func (p *Provisioner) requestLimitPermits(ctx context.Context, nodePool *v1.NodePool, n *scheduler.NodeClaim, replacing []string) (scheduler.Permits, error) {
	value := MaxCapacity(n.InstanceTypeOptions)
	var permits scheduler.Permits
	// A static NodePool only limits its node count, which its NodeClaims' node count permits count.
	if nodePool.Spec.Replicas == nil && len(nodePool.Spec.Limits) > 0 {
		permit := p.usage.RequestPermit(n.Name, nodePool.Name, corev1.ResourceList(nodePool.Spec.Limits), value, replacing)
		if permit == nil {
			return nil, serrors.Wrap(fmt.Errorf("all available instance types exceed limits for nodepool"), "NodePool", klog.KObj(nodePool))
		}
		permits = append(permits, permit)
	}
	if !options.FromContext(ctx).FeatureGates.CapacityQuota {
		return permits, nil
	}
	if !p.capacityQuotas.Synced() {
		permits.Surrender()
		return nil, ErrCapacityQuotasNotSynced
	}
	quotaPermit, refused := p.quotas.RequestPermit(n.Name, capacityquota.LaunchRequirements(n.Requirements, n.InstanceTypeOptions), value, replacing)
	if refused != nil {
		// A refused RequestPermit issues nothing; surrendering what it returned keeps that true if it ever returns one.
		quotaPermit.Surrender()
		permits.Surrender()
		// A quota that isn't enforced as RequestPermit admits is no limit yet, and the next round retries, as before the
		// CapacityQuota store syncs.
		if refused.NotSynced {
			return nil, serrors.Wrap(ErrCapacityQuotasNotSynced, "NodePool", klog.KObj(nodePool), "CapacityQuota", klog.KRef("", refused.Quota))
		}
		return nil, serrors.Wrap(fmt.Errorf("all available instance types exceed limits for capacityquota"), "NodePool", klog.KObj(nodePool), "CapacityQuota", klog.KRef("", refused.Quota))
	}
	if quotaPermit != nil {
		permits = append(permits, quotaPermit)
	}
	return permits, nil
}

// MaxCapacity is the most a NodeClaim with these instance type options could count against a limit once it launches:
// the largest capacity of each resource among them, and one resources.Node.
func MaxCapacity(instanceTypes []*cloudprovider.InstanceType) corev1.ResourceList {
	return lo.Assign(resources.MaxResources(lo.Map(instanceTypes, func(it *cloudprovider.InstanceType, _ int) corev1.ResourceList { return it.Capacity })...),
		corev1.ResourceList{resources.Node: resource.MustParse("1")})
}
