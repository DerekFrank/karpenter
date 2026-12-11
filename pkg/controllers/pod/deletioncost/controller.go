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

package deletioncost

import (
	"context"
	"fmt"
	"iter"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/writer"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/singleton"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpdb "sigs.k8s.io/karpenter/pkg/cluster/pdb"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	// revalidationPeriod is the longest the controller skips its work while nothing it wakes on changes. Some inputs of
	// the ranking show only with time, or aren't in a store it wakes on: disruption budget schedules,
	// PodDisruptionBudgets and VPA predictions.
	revalidationPeriod = 5 * time.Minute
	// At ~30 pods/node this keeps worst-case per-cycle pod writes near the
	// RFC's 1,500 write target.
	maxNodesPerCycle = 50
)

type Controller struct {
	clock         clock.Clock
	kubeClient    writer.Client
	cloudProvider cloudprovider.CloudProvider
	nodeClaims    *nodeclaim.Store
	podsByNode    clusterpod.Reader
	pdbs          clusterpdb.Reader
	nodes         clusternode.Reader
	nodePools     *nodepool.Store
	instanceTypes *instancetype.Stores
	queue         *Queue

	// changes counts the changes of what the controller wakes on. ranked is whether a run has ranked the nodes, and
	// rankedChanges and rankedAt the count it saw and when.
	changes       atomic.Uint64
	ranked        bool
	rankedChanges uint64
	rankedAt      time.Time
}

func NewController(
	clk clock.Clock,
	kubeClient writer.Client,
	cloudProvider cloudprovider.CloudProvider,
	nodeClaims *nodeclaim.Store,
	podsByNode clusterpod.Reader,
	pdbs clusterpdb.Reader,
	nodes clusternode.Reader,
	nodePools *nodepool.Store,
	instanceTypes *instancetype.Stores,
	queue *Queue,
) *Controller {
	return &Controller{
		instanceTypes: instanceTypes,
		clock:         clk,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodeClaims:    nodeClaims,
		podsByNode:    podsByNode,
		pdbs:          pdbs,
		nodes:         nodes,
		nodePools:     nodePools,
		queue:         queue,
	}
}

// Register wakes the controller on what disruption wakes on, which decides how disruption would rank the nodes: the
// NodeClaim store narrowed to disruption's inputs, a managed NodePool's spec changing, through its generation, and the
// instance types' shapes and offerings' terms, with their NodeOverlays. Each change counts, so that the controller skips its work until one comes, or for revalidationPeriod.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(singleton.Source()).
		WatchesRawSource(c.wakes()).
		Complete(singleton.AsReconciler(c))
}

// wakes is the NodeClaim store narrowed to disruption's inputs, the NodePool store narrowed to each managed NodePool's
// generation, and the instance types' shapes and offerings' terms the ranking prices nodes by, with their NodeOverlays,
// each change of which counts.
func (c *Controller) wakes() source.SyncingSource {
	return karpenterstate.Wake(c.countChange, nodeclaim.DisruptionSource(c.nodeClaims.Reader, c.nodes), disruption.NodePoolSpecSource(c.nodePools, c.cloudProvider),
		c.instanceTypes.InstanceTypes.Source(instancetype.Shapes(c.instanceTypes.InstanceTypes.Reader)),
		c.instanceTypes.Offerings.Source(instancetype.Terms(c.instanceTypes.Offerings.Reader)))
}

func (c *Controller) countChange() { c.changes.Add(1) }

func (c *Controller) Name() string {
	return "pod.deletioncost"
}

// Reconcile enqueues annotation writes and returns without waiting for the
// Queue to drain.
func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	// Recorded only after enqueueing succeeds, so a mid-reconcile error retries
	// against the same state. Do not hoist the assignment up here.
	changes := c.changes.Load()
	if c.ranked && changes == c.rankedChanges && c.clock.Since(c.rankedAt) < revalidationPeriod {
		log.FromContext(ctx).V(1).Info("no changes detected, skipping pod deletion cost update")
		return reconciler.Result{RequeueAfter: revalidationPeriod - c.clock.Since(c.rankedAt)}, nil //statelint:poll PodDisruptionBudgets and VPA predictions, which no store holds, and budget schedules
	}

	// RankNodes reads the nodes from cluster state; skip the NodePool lookups when there are none. A node appearing
	// wakes the controller.
	if _, ok := first(c.nodeClaims.List(client.UnsafeDisableDeepCopy)); !ok {
		return reconciler.Result{}, nil
	}

	// Shared with consolidation so both resolve instance types identically.
	nodePoolMap, nodePoolToInstanceTypesMap := disruption.BuildNodePoolMap(ctx, c.nodePools, c.cloudProvider, c.instanceTypes)

	groupA, groupBC, groupD, err := RankNodes(ctx, c.pdbs, c.clock, c.nodeClaims, c.podsByNode, c.nodePools, nodePoolMap, nodePoolToInstanceTypesMap)
	if err != nil {
		return reconciler.Result{}, fmt.Errorf("ranking nodes, %w", err)
	}
	perNodePool := c.enqueueAnnotationWrites(ctx, groupA, groupBC, groupD)

	// Reset before Set so pools whose count fell to zero don't linger.
	nodesWithPendingAnnotationWrites.Reset()
	total := 0
	for np, count := range perNodePool {
		nodesWithPendingAnnotationWrites.Set(float64(count), map[string]string{metrics.NodePoolLabel: np})
		total += count
	}

	c.ranked, c.rankedChanges, c.rankedAt = true, changes, c.clock.Now()

	if total > 0 {
		log.FromContext(ctx).V(1).WithValues("nodeCount", total).Info("enqueued pod deletion cost annotation writes")
	}
	return reconciler.Result{RequeueAfter: revalidationPeriod}, nil //statelint:poll PodDisruptionBudgets and VPA predictions, which no store holds, and budget schedules
}

// Group A bypasses the per-cycle cap so nodes already being torn down always
// annotate promptly. Returns per-nodepool counts of nodes annotated.
func (c *Controller) enqueueAnnotationWrites(ctx context.Context, groupA, groupBC, groupD []nodeclaim.Entry) map[string]int {
	perNodePool := map[string]int{}
	for _, node := range groupA {
		c.tryEnqueueNode(ctx, node, math.MinInt32, false, perNodePool)
	}
	n := len(groupBC)
	written := c.enqueueCapped(ctx, groupBC, maxNodesPerCycle, perNodePool, func(i int) (int, bool) {
		return RankForBC(i, n), false
	})
	c.enqueueCapped(ctx, groupD, maxNodesPerCycle-written, perNodePool, func(_ int) (int, bool) {
		return 0, true
	})
	return perNodePool
}

func (c *Controller) tryEnqueueNode(_ context.Context, node nodeclaim.Entry, rank int, cleanup bool, perNodePool map[string]int) bool {
	pods := clusterpod.BoundTo(c.podsByNode, nodeclaim.LinkedViewOfNodeClaim(node).NodeName())
	// kube-controller-manager's ReplicaSet controller is the only in-tree consumer
	// of corev1.PodDeletionCost, so writing it on a pod controlled by any other
	// kind has no effect. Filter before the no-op guard so the guard, the enqueue
	// and the cap all read the same pod set.
	pods = lo.Filter(pods, func(pod *corev1.Pod, _ int) bool { return podutils.IsControlledByReplicaSet(pod) })
	if !nodeMutatesAnyPod(pods, rank, cleanup) {
		return false
	}
	for _, pod := range pods {
		c.queue.Add(pod, rank, cleanup)
	}
	perNodePool[labelsOf(node)[v1.NodePoolLabelKey]]++
	return true
}

func (c *Controller) enqueueCapped(ctx context.Context, nodes []nodeclaim.Entry, budget int, perNodePool map[string]int, rankAt func(i int) (int, bool)) int {
	if budget <= 0 {
		return 0
	}
	count := 0
	for i, node := range nodes {
		if count >= budget {
			break
		}
		rank, cleanup := rankAt(i)
		if c.tryEnqueueNode(ctx, node, rank, cleanup, perNodePool) {
			count++
		}
	}
	return count
}

func nodeMutatesAnyPod(pods []*corev1.Pod, rank int, cleanup bool) bool {
	for _, pod := range pods {
		if !podHasDesiredAnnotation(pod, rank, cleanup) {
			return true
		}
	}
	return false
}

// Shared with Queue.matchesDesired so the controller's no-op guard and the
// queue's idempotency short-circuit read the same rule.
func podHasDesiredAnnotation(pod *corev1.Pod, rank int, cleanup bool) bool {
	if cleanup {
		_, has := pod.Annotations[corev1.PodDeletionCost]
		return !has
	}
	return pod.Annotations[corev1.PodDeletionCost] == strconv.Itoa(rank)
}

// first returns the first value of seq, and whether it has one.
func first[K, V any](seq iter.Seq2[K, V]) (V, bool) {
	for _, v := range seq {
		return v, true
	}
	var zero V
	return zero, false
}
