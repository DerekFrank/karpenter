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

package disruption

import (
	"sync/atomic"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/cluster"

	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
)

// revalidationPeriod is the longest the controller goes without running, and the longest a consolidation method skips
// its work while nothing it watches changes. Some inputs show only with time, or aren't in a store the controller
// watches: disruption budget schedules, repair policy tolerations, nominations lapsing, do-not-disrupt durations,
// PodDisruptionBudgets and VPA predictions. Offering availability, prices, reservation capacity and NodeOverlay prices
// wake it through the Offerings store, and instance types and NodeOverlay capacity through the InstanceTypes store.
const revalidationPeriod = 5 * time.Minute

// changes counts the changes to the stores the disruption controller wakes on, so that a consolidation method that
// found nothing to do skips its work until one comes: it's the "woken since the method last ran" bit, kept per method
// as the count it last saw.
type changes struct{ n atomic.Uint64 }

func (c *changes) add()          { c.n.Add(1) }
func (c *changes) count() uint64 { return c.n.Load() }

// changeTracker is a method that skips its work while nothing changes, as consolidation does.
type changeTracker interface{ trackChanges(*changes) }

// wakes are the sources the controller wakes on. Each change of the NodeClaim and Node stores' inputs, of an
// offering's terms (instancetype.Terms), of an instance type's shape (instancetype.Shapes), and of a
// NodeClass's feed status (nodeclass.FeedInputs), which ends the wait on pending instance types, counts, as the sources enqueue it, so the run it wakes sees it, and so
// does a managed NodePool's spec changing, through its generation. The cluster's counts changing NodeClaimsLaunched,
// which ends the wait on it once the counts hold the change, doesn't count, since a launch also changes the NodeClaim's
// inputs, and neither does a NodePool's drift back-off window arming, which only drift reads. Nothing expires a window:
// the controller requeues at its end (DriftBackoff.nextWindowEnd).
func (c *Controller) wakes() source.SyncingSource {
	return karpenterstate.WakeSource(nil,
		cluster.LaunchedSource(c.clusters),
		c.nodePools.Source(karpenterstate.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) clusternodepool.DriftBackoff {
			return clusternodepool.DriftBackoffOf(e)
		})),
		karpenterstate.WakeSource(c.changes.add, nodeclaim.DisruptionSource(c.nodeClaims.Reader, c.nodes.Reader), node.RepairSource(c.nodes.Reader), NodePoolSpecSource(c.nodePools, c.cloudProvider),
			c.instanceTypes.Offerings.Source(instancetype.Terms(c.instanceTypes.Offerings.Reader)),
			c.instanceTypes.InstanceTypes.Source(instancetype.Shapes(c.instanceTypes.InstanceTypes.Reader)), nodeclass.Source(c.nodeClasses, nodeclass.FeedInputs)),
	)
}

// NodePoolSpecSource is the NodePool store narrowed to each managed NodePool's generation, which changes with its spec,
// for the controllers that decide on the NodePools' specs as disruption does.
func NodePoolSpecSource(nodePools *clusternodepool.Store, cp cloudprovider.CloudProvider) source.SyncingSource {
	return nodePools.Source(karpenterstate.SubsetOf(nodePools.Reader, func(_ string, e clusternodepool.Entry) managedSpec {
		if !nodepoolutils.IsManaged(e.Object, cp) {
			return managedSpec{}
		}
		return managedSpec{Managed: true, Generation: e.Object.Generation}
	}))
}

// managedSpec is what NodePoolSpecSource reads of a NodePool's entry: whether it's managed, and, while it is, its
// generation.
//
// +state:equal
type managedSpec struct {
	Managed    bool
	Generation int64
}

// wakePeriod is the shortest time between two wakes of the controller. A scale-out changes disruption's inputs on
// every NodeClaim it launches, and each pass reads every candidate, so a burst of changes runs one pass a period
// rather than one per change.
const wakePeriod = time.Second

// coalescedWakes are the controller's wakes, enqueued at most once a wakePeriod.
func (c *Controller) coalescedWakes() source.SyncingSource {
	return utilscontroller.Coalesce(c.wakes(), wakePeriod, clock.RealClock{})
}
