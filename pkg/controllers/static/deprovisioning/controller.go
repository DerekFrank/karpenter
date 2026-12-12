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

package static

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/writer"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/injection"

	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"

	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	TerminationReason = "overprovisioned"
)

type Controller struct {
	kubeClient    writer.Client
	cloudProvider cloudprovider.CloudProvider
	nodePools     *clusternodepool.Store
	// nodeClaims and pods are the stores the NodePool's members and the pods bound to a candidate's Node are read from,
	// which the controller requires.
	nodeClaims *nodeclaim.Store
	// nodes are the Nodes whose entries hold the usage of the pods bound to each candidate.
	nodes    clusternode.Reader
	pods     *clusterpod.Store
	clock    clock.Clock
	recorder events.Recorder
	// active wakes the controller on each static NodePool's activeNodeClaims, built in Register.
	active source.SyncingSource
}

// activeNodeClaims are a static NodePool's active NodeClaims, which are what it deprovisions down to, and its replicas.
// The count comes from NodePools, where a NodeClaim stops being active once it's deleting or disrupted. The Source
// compares it with and without permits, and Reconcile reads it without, so a permitted replacement that becomes a
// real NodeClaim, which moves only the count without permits, wakes it. Static is whether the NodePool is a static NodePool
// of the cloud provider, the only kind it has a count for.
//
// +state:equal
type activeNodeClaims struct {
	Static   bool
	Active   int
	Replicas int64
}

// activeNodeClaimsOf is the activeNodeClaims of a static NodePool of the cloud provider, and the zero activeNodeClaims
// for any other.
func (c *Controller) activeNodeClaimsOf(_ string, e clusternodepool.Entry) activeNodeClaims {
	np := e.Object
	if np == nil || !nodepoolutils.IsManaged(np, c.cloudProvider) || !nodepoolutils.IsStatic(np) {
		return activeNodeClaims{}
	}
	return activeNodeClaims{Static: true, Active: e.Derived.NodeClaims.Active, Replicas: lo.FromPtr(np.Spec.Replicas)}
}

func NewController(kubeClient writer.Client, nodePools *clusternodepool.Store, nodeClaims *nodeclaim.Store, nodes clusternode.Reader, pods *clusterpod.Store,
	cloudProvider cloudprovider.CloudProvider, clock clock.Clock, recorder events.Recorder) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodePools:     nodePools,
		nodeClaims:    nodeClaims,
		nodes:         nodes,
		pods:          pods,
		clock:         clock,
		recorder:      recorder,
	}
}

func (c *Controller) Name() string {
	return "static.deprovisioning"
}

// Reconcile deletes the NodeClaims the static NodePool the request names is over its replicas by. It only reads the
// store's NodePool.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	e, ok := c.nodePools.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	np := e.Object

	if !nodepoolutils.IsManaged(np, c.cloudProvider) || np.Spec.Replicas == nil || !np.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}

	// The NodePool's NodeClaims alone, without the permits for those about to be created.
	nodePool, _ := c.nodePools.Get(np.Name, karpenterstate.WithoutPermits())
	runningNodeClaims := nodePool.Derived.NodeClaims.Active
	desiredReplicas := lo.FromPtr(np.Spec.Replicas)
	// To avoid race conditions between deprovisioning and the disruption controller,
	// we only include running NodeClaims when counting for deprovisioning purposes.
	// Including both active NodeClaims and those pending disruption could cause us
	// to temporarily exceed the desired replica count while replacements are being created.
	nodeClaimsToDeprovision := int64(runningNodeClaims) - desiredReplicas

	// Only handle scale down - scale up is handled by provisioning controller
	if nodeClaimsToDeprovision <= 0 {
		return reconcile.Result{}, nil
	}

	log.FromContext(ctx).WithValues("current", runningNodeClaims, "desired", desiredReplicas, "deprovision-count", nodeClaimsToDeprovision).
		Info("deprovisioning nodeclaims to satisfy replica count")

	// Get deprovisioning candidates
	candidates := c.getDeprovisioningCandidates(ctx, np, int(nodeClaimsToDeprovision))

	scaleDownErrs := make([]error, len(candidates))
	// Terminate selected NodeClaims
	workqueue.ParallelizeUntil(ctx, len(candidates), len(candidates), func(i int) {
		candidate := candidates[i]

		if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
			return c.kubeClient.Delete(ctx, candidate)
		}); err != nil && client.IgnoreNotFound(err) != nil {
			scaleDownErrs[i] = err
			return
		}

		log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(candidate)).V(1).Info("deleting nodeclaim")
	})

	if scaleDownErr := multierr.Combine(scaleDownErrs...); scaleDownErr != nil {
		return reconcile.Result{}, fmt.Errorf("failed to deprovision nodeclaims, %w", scaleDownErr)
	}
	return reconcile.Result{}, nil
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	// active narrows the NodePool fields to the count this controller decides on, so it reconciles a NodePool that may
	// be over its replicas, and not one whose deleting NodeClaims, reservations, usage or health changed.
	c.active = c.nodePools.Source(karpenterstate.SubsetOf(c.nodePools.Reader, c.activeNodeClaimsOf))
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		// A NodePool appearing or its replicas changing, a NodeClaim being created, or one that stops deleting, can put
		// the NodePool over its replicas.
		WatchesRawSource(c.active).
		WithOptions(controller.Options{MaxConcurrentReconciles: 10}).
		Complete(c)
}

// Returns NodeClaims suitable for deprovisioning, prioritizing:
// 1. Unresolved NodeClaims (no ProviderID yet - haven't launched)
// 2. Empty nodes (nodes with no pods or only DaemonSet pods without do-not-disrupt annotation)
// 3. If more nodes needed, nodes with lowest disruption cost (nodes with pods that have do-not-disrupt will have highest cost)
func (c *Controller) getDeprovisioningCandidates(ctx context.Context, np *v1.NodePool, count int) []*v1.NodeClaim {
	candidates := make([]*v1.NodeClaim, 0, count)

	// Unresolved NodeClaims (haven't launched yet or that failed Create call), from the NodePool's index in cluster state
	for _, nc := range lo.Slice(clusternodepool.UnlaunchedNodeClaims(c.nodeClaims.Reader, np.Name), 0, count) {
		candidates = append(candidates, nc.DeepCopy())
	}
	remaining := count - len(candidates)

	if remaining == 0 {
		return candidates
	}

	// The NodePool's launched NodeClaims, from the NodeClaims' index by NodePool
	nodes := lo.Filter(clusternodepool.LaunchedNodes(c.nodeClaims.Reader, np.Name), func(n nodeclaim.Entry, _ int) bool {
		return !nodeclaim.LinkedViewOfNodeClaim(n).Deleting()
	})

	// Resolved nodes (empty first, then by disruption cost)
	for _, nc := range c.resolvedDeprovisioningCandidates(ctx, nodes, np, remaining) {
		candidates = append(candidates, nc.DeepCopy())
	}

	return candidates
}

// isEmpty returns whether the node has no pods, or only DaemonSet pods without an active do-not-disrupt annotation. The
// counts decide a node without pods, or with a pod no DaemonSet owns. A node with only DaemonSet pods needs the pods
// themselves, to check their do-not-disrupt annotations against the clock.
func (c *Controller) isEmpty(node nodeclaim.Entry) bool {
	// A view whose Node is being relinked has no usage to count, so its pods decide.
	if view := nodeclaim.ViewOfNodeClaim(node, c.nodes); !view.Relinking() {
		bound, daemonSet := podCounts(view)
		if bound == 0 {
			return true
		}
		if daemonSet < bound {
			return false
		}
	}
	pods := clusterpod.BoundTo(c.pods.Reader, nodeclaim.LinkedViewOfNodeClaim(node).NodeName())
	return len(pods) == 0 || lo.EveryBy(pods, pod.IsOwnedByDaemonSet) && lo.NoneBy(pods, func(p *corev1.Pod) bool { return pod.IsDoNotDisruptActive(p, c.clock, c.recorder) })
}

// podCounts returns the number of pods bound to the node and how many of them DaemonSets own, from the requests cluster
// state derives about the node. They count pods because cluster state adds a request of exactly one of the pods
// resource for each pod bound to a node, whatever the pod itself requests (the pod's contribution to its Node).
func podCounts(view nodeclaim.NodeView) (pods, daemonSetPods int64) {
	requests, daemonSetRequests := view.PodRequests(), view.DaemonSetRequests()
	return requests.Pods().Value(), daemonSetRequests.Pods().Value()
}

// resolvedDeprovisioningCandidates returns resolved NodeClaims (those with ProviderID) up to the specified count,
// prioritizing empty nodes first, then nodes with lowest disruption cost
func (c *Controller) resolvedDeprovisioningCandidates(ctx context.Context, nodes []nodeclaim.Entry, np *v1.NodePool, count int) []*v1.NodeClaim {
	if len(nodes) == 0 {
		return nil
	}

	candidates := make([]*v1.NodeClaim, 0, count)

	// Priority 1: Empty nodes
	emptyNodes := lo.Filter(nodes, func(node nodeclaim.Entry, _ int) bool { return c.isEmpty(node) })

	for _, node := range lo.Slice(emptyNodes, 0, count) {
		candidates = append(candidates, node.Object)
	}

	remaining := count - len(candidates)

	if remaining == 0 {
		return candidates
	}

	// Get non-empty nodes with their costs
	type NonEmptyNode struct {
		node            nodeclaim.Entry
		pods            []*corev1.Pod
		hasDoNotDisrupt bool
	}

	emptyNodesSet := sets.New(lo.Map(emptyNodes, func(node nodeclaim.Entry, _ int) string { return node.Object.Name })...)
	nonEmptyNodes := lo.FilterMap(nodes, func(node nodeclaim.Entry, _ int) (NonEmptyNode, bool) {
		if emptyNodesSet.Has(node.Object.Name) {
			return NonEmptyNode{}, false
		}

		// Ranking needs the pods themselves: their do-not-disrupt annotations against the clock, and their eviction costs,
		// which DaemonSet pods count toward here, unlike the node's derived DisruptionCost.
		pods := clusterpod.BoundTo(c.pods.Reader, nodeclaim.LinkedViewOfNodeClaim(node).NodeName())

		return NonEmptyNode{
			node:            node,
			pods:            pods,
			hasDoNotDisrupt: lo.SomeBy(pods, func(p *corev1.Pod) bool { return pod.IsDoNotDisruptActive(p, c.clock, c.recorder) }),
		}, true
	})

	slices.SortFunc(nonEmptyNodes, func(i, j NonEmptyNode) int {
		// If one node has do-not-disrupt pods and the other doesn't, the one without should come first
		if i.hasDoNotDisrupt != j.hasDoNotDisrupt {
			return lo.Ternary(i.hasDoNotDisrupt, 1, -1)
		}
		// If neither has do-not-disrupt pods, compare their costs
		return cmp.Compare(
			disruptionutils.ReschedulingCost(ctx, i.pods)*disruptionutils.LifetimeRemaining(c.clock, np, i.node.Object),
			disruptionutils.ReschedulingCost(ctx, j.pods)*disruptionutils.LifetimeRemaining(c.clock, np, j.node.Object),
		)
	})

	// Take the remaining needed nodes with lowest cost
	for _, nwc := range lo.Slice(nonEmptyNodes, 0, remaining) {
		candidates = append(candidates, nwc.node.Object)
	}

	return candidates
}
