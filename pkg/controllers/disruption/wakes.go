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
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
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
// offering's terms (InstanceTypes.Terms), of an instance type's shape (InstanceTypes.Shapes), and of a
// NodeClass's feed status (karpentercluster.FeedInputs), which ends the wait on pending instance types, counts, as the sources enqueue it, so the run it wakes sees it, and so
// does a managed NodePool's spec changing, through its generation. The cluster's counts changing NodeClaimsLaunched,
// which ends the wait on it once the counts hold the change, doesn't count, since a launch also changes the NodeClaim's
// inputs, and neither does a NodePool's drift back-off window arming or expiring, which only drift reads.
func (c *Controller) wakes() source.SyncingSource {
	return karpenterstate.Wake(nil,
		c.clusters.LaunchedSource(),
		c.nodePools.Source(karpenterstate.SemanticTileOf(c.nodePools.Reader, func(_ string, e karpentercluster.NodePoolEntry) any {
			// The window's level and end, as values the semantic comparison can compare.
			w := karpentercluster.DriftWindowOf(e)
			return [2]int64{int64(w.Level), lo.Ternary(w.Until.IsZero(), 0, w.Until.UnixNano())}
		})),
		karpenterstate.Wake(c.changes.add, c.nodeClaims.DisruptionSource(), c.nodes.RepairSource(), NodePoolSpecSource(c.nodePools, c.cloudProvider),
			c.instanceTypes.Offerings.Source(c.instanceTypes.Terms), c.instanceTypes.Source(c.instanceTypes.Shapes), c.nodeClasses.Source(karpentercluster.FeedInputs)),
	)
}

// NodePoolSpecSource is the NodePool store narrowed to each managed NodePool's generation, which changes with its spec,
// for the controllers that decide on the NodePools' specs as disruption does.
func NodePoolSpecSource(nodePools *karpentercluster.NodePools, cp cloudprovider.CloudProvider) source.SyncingSource {
	return nodePools.Source(karpenterstate.SemanticTileOf(nodePools.Reader, func(_ string, e karpentercluster.NodePoolEntry) any {
		if !nodepoolutils.IsManaged(e.Object, cp) {
			return nil
		}
		return e.Object.Generation
	}))
}

// wakePeriod is the shortest time between two wakes of the controller. A scale-out changes disruption's inputs on
// every NodeClaim it launches, and each pass reads every candidate, so a burst of changes runs one pass a period, as
// mainline's one-second requeue while cluster state wasn't synced did, rather than one per change.
const wakePeriod = time.Second

// coalescedWakes are the controller's wakes, enqueued at most once a wakePeriod.
func (c *Controller) coalescedWakes() source.SyncingSource {
	return coalesce(c.wakes(), wakePeriod, clock.RealClock{})
}

// coalesce returns src with its wakes enqueued at most once a period, timed by clk, the clock of the queue's delays:
// the first wake after a quiet period is enqueued at once, and the wakes within a period of it are enqueued once, as
// the period ends, so that the pass it runs sees every one of them.
func coalesce(src source.SyncingSource, period time.Duration, clk clock.PassiveClock) source.SyncingSource {
	return coalesced{SyncingSource: src, period: period, clock: clk}
}

type coalesced struct {
	source.SyncingSource
	period time.Duration
	clock  clock.PassiveClock
}

func (c coalesced) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return c.SyncingSource.Start(ctx, &coalescingQueue{TypedRateLimitingInterface: queue, period: c.period, clock: c.clock})
}

// coalescingQueue is a queue whose Add enqueues at most once a period.
type coalescingQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	period time.Duration
	clock  clock.PassiveClock

	mu sync.Mutex
	// next is when the last Add was, or is due to be, enqueued.
	next time.Time
}

func (q *coalescingQueue) Add(item reconcile.Request) {
	q.mu.Lock()
	now := q.clock.Now()
	switch {
	case now.Before(q.next):
		// An Add is due after this one, and the pass it runs sees this change.
		q.mu.Unlock()
		return
	case now.Before(q.next.Add(q.period)):
		q.next = q.next.Add(q.period)
		due := q.next.Sub(now)
		q.mu.Unlock()
		q.AddAfter(item, due)
		return
	default:
		q.next = now
		q.mu.Unlock()
		q.TypedRateLimitingInterface.Add(item)
	}
}
