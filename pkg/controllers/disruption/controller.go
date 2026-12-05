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
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/singleton"
	"github.com/awslabs/operatorpkg/status"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// launchedNodeClaims returns the entries of the launched NodeClaims, the nodes disruption considers, with the store's
// own objects: a caller copies one before changing or writing it. Disruption reads only the NodeClaim store for nodes;
// the scheduling simulations read the rest of the cluster's capacity through the provisioner.
func launchedNodeClaims(nodeClaims *karpentercluster.NodeClaims) []karpentercluster.NodeClaimEntry {
	var nodes []karpentercluster.NodeClaimEntry
	for _, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
		if karpentercluster.Launched(e) {
			nodes = append(nodes, e)
		}
	}
	return nodes
}

// nominated returns whether the NodeClaim's node is nominated for a pending pod now, read from the store as it is now.
func nominated(nodeClaims *karpentercluster.NodeClaims, nodeClaimName string, now time.Time) bool {
	e, ok := nodeClaims.Get(nodeClaimName, client.UnsafeDisableDeepCopy)
	return ok && karpentercluster.Nominated(e, now)
}

// hasBufferPods returns whether the provisioner's last pass placed a virtual buffer pod on the NodeClaim's node, read
// from the store as it is now.
func hasBufferPods(nodeClaims *karpentercluster.NodeClaims, nodeClaimName string) bool {
	e, _ := nodeClaims.Get(nodeClaimName, client.UnsafeDisableDeepCopy)
	return karpentercluster.HasBufferPods(e)
}

type Controller struct {
	queue      *Queue
	kubeClient client.Client
	// nodeClaims are the managed nodes, and nodes the Nodes, whose repair policy matches wake the controller.
	nodeClaims *karpentercluster.NodeClaims
	nodes      *node.Store
	clusters   *karpentercluster.Clusters
	podsByNode *pod.Index[string]
	// instanceTypes are read for each candidate's NodePool's instance types, and nodeClasses wake a pass that waits for
	// a NodePool's pending instance types.
	instanceTypes *karpentercluster.InstanceTypes
	nodeClasses   *karpentercluster.NodeClasses
	nodePools     *karpentercluster.NodePools
	provisioner   *provisioning.Provisioner
	recorder      events.Recorder
	clock         clock.Clock
	cloudProvider cloudprovider.CloudProvider
	methods       []Method
	mu            sync.Mutex
	lastRun       map[string]time.Time

	// changes counts the changes of what the controller wakes on, and the NodePools'.
	changes *changes
}

type ControllerOptions struct {
	methods []Method
}

func WithMethods(methods ...Method) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.methods = methods
	}
}

func NewController(ctx context.Context, clk clock.Clock, kubeClient client.Client, provisioner *provisioning.Provisioner,
	cp cloudprovider.CloudProvider, recorder events.Recorder, nodeClaims *karpentercluster.NodeClaims, nodes *node.Store,
	clusters *karpentercluster.Clusters, podsByNode *pod.Index[string], instanceTypes *karpentercluster.InstanceTypes,
	nodeClasses *karpentercluster.NodeClasses, repairPolicyMatcher *repair.PolicyMatcher, nodePools *karpentercluster.NodePools, queue *Queue,
	opts ...option.Function[ControllerOptions]) *Controller {

	o := option.Resolve(append([]option.Function[ControllerOptions]{WithMethods(NewMethods(ctx, clk, nodeClaims, nodes, podsByNode, instanceTypes,
		repairPolicyMatcher, nodePools, kubeClient, provisioner, cp, recorder, queue)...)}, opts...)...)
	return &Controller{
		queue:         queue,
		clock:         clk,
		kubeClient:    kubeClient,
		nodeClaims:    nodeClaims,
		nodes:         nodes,
		clusters:      clusters,
		podsByNode:    podsByNode,
		instanceTypes: instanceTypes,
		nodeClasses:   nodeClasses,
		nodePools:     nodePools,
		provisioner:   provisioner,
		recorder:      recorder,
		cloudProvider: cp,
		lastRun:       map[string]time.Time{},
		changes:       &changes{},
		methods:       o.methods,
	}
}

// NewMethods returns the disruption methods, in the order they run. repairPolicyMatcher is the matcher cluster state
// matches Nodes with, nil when node repair is disabled.
func NewMethods(ctx context.Context, clk clock.Clock, nodeClaims *karpentercluster.NodeClaims, nodes *node.Store,
	podsByNode *pod.Index[string], instanceTypes *karpentercluster.InstanceTypes, repairPolicyMatcher *repair.PolicyMatcher,
	nodePools *karpentercluster.NodePools, kubeClient client.Client, provisioner *provisioning.Provisioner, cp cloudprovider.CloudProvider,
	recorder events.Recorder, queue *Queue) []Method {
	c := MakeConsolidation(clk, nodeClaims, nodes, podsByNode, instanceTypes, nodePools, kubeClient, provisioner, cp, recorder, queue)
	methods := []Method{}
	// Repair runs first: fixing a fault outranks any discretionary rebalance. Do not register the method while the
	// feature gate is disabled, since candidate construction performs cluster-wide API and scheduling work.
	// --legacy-node-repair runs the legacy node.health controller in place of this method.
	if options.FromContext(ctx).FeatureGates.NodeRepair && !options.FromContext(ctx).LegacyNodeRepair {
		methods = append(methods, NewRepair(c, repairPolicyMatcher))
	}
	return append(methods, []Method{
		// Delete empty nodes across all consolidation policies (WhenEmpty, WhenEmptyOrUnderutilized, Balanced).
		NewEmptiness(c),
		// Terminate and create replacement for drifted NodeClaims in Static NodePool
		NewStaticDrift(nodePools, provisioner, recorder, queue.backoff),
		// Terminate any NodeClaims that have drifted from provisioning specifications, allowing the pods to reschedule.
		NewDrift(kubeClient, provisioner, recorder, clk, queue.backoff),
		// Attempt to identify multiple NodeClaims that we can consolidate simultaneously to reduce pod churn
		NewMultiNodeConsolidation(c),
		// And finally fall back our single NodeClaim consolidation to further reduce cluster cost.
		NewSingleNodeConsolidation(c),
	}...)
}

func (c *Controller) Name() string {
	return "disruption"
}

// Register wakes the controller on the changes that can open a disruption decision, and has the consolidation methods
// skip their work until one comes:
//   - the NodeClaim store, narrowed to disruption's inputs (NodeClaims.DisruptionSource): a NodeClaim coming,
//     launching, linking its Node, starting to delete or going; being marked for deletion; its Drifted,
//     Consolidatable or Rebooting condition or its do-not-disrupt annotation changing; or its buffer pods coming or going. Its
//     nomination, status heartbeats and other conditions don't wake it. The same source carries its Node's inputs, on
//     the NodeClaim's entry: the Node initializing or its do-not-disrupt annotation changing; and its pods' usage, as
//     a pod binds to it or leaves it, starts to terminate, or gains or loses the do-not-disrupt annotation. A pod's
//     status, its other metadata, pods waiting to schedule, which have no Node, and the Node's heartbeat don't wake
//     it.
//   - the Node store, narrowed to each managed Node's repair policy matches (Nodes.RepairSource): their number
//     changing, on the Node's entry, which repair reads by following its NodeClaim's link.
//   - a managed NodePool's spec changing, through its generation (NodePoolSpecSource).
//   - the cluster's LaunchedSource: the counts NodeClaimsLaunched reads changing it, which ends the wait on it once
//     they hold the change. It doesn't count as a change for consolidation, since a launch also changes the
//     NodeClaim's inputs.
//   - the NodePool store, narrowed to each NodePool's drift back-off window: a window arming, or lapsing, which makes
//     the NodePool's drifted nodes candidates again. It doesn't count as a change for consolidation.
//
// The controller runs every revalidationPeriod, polling the inputs it names.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	for _, method := range c.methods {
		if t, ok := method.(changeTracker); ok {
			t.trackChanges(c.changes)
		}
	}
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(singleton.Source()).
		WatchesRawSource(karpenterstate.Requires(c.nodeClaims, c.nodes, c.clusters, c.nodePools)).
		// Every source enqueues the same empty request, so the controller runs once for each burst of changes.
		WatchesRawSource(c.wakes()).
		Complete(singleton.AsReconciler(c))
}

func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	// this won't catch if the reconciler loop hangs forever, but it will catch other issues
	c.logAbnormalRuns(ctx)
	defer c.logAbnormalRuns(ctx)
	c.recordRun("disruption-loop")

	// Log if there are any budgets that are misconfigured that weren't caught by validation.
	// Only validate the first reason, since CEL validation will catch invalid disruption reasons
	c.logInvalidBudgets(ctx)

	// A NodeClaim that's launching isn't a node in cluster state yet, so a decision made now would be made off a
	// smaller subset of nodes than actually exist. The cluster's counts wake the controller once they launch.
	if !c.clusters.NodeClaimsLaunched() {
		return reconciler.Result{}, nil
	}
	// A NodePool whose NodeClass's instance types are pending, which the feed hasn't asked the provider about at its
	// current generation, would be left out of every simulation, so a decision made now could replace nodes onto the
	// other NodePools. The NodeClasses wake the controller once the feed publishes them or fails to; a NodePool whose
	// NodeClass failed is left out, so that one broken NodeClass can't block disruption.
	nodePools, err := nodepoolutils.ListManaged(ctx, c.kubeClient, c.cloudProvider)
	if err != nil {
		return reconciler.Result{}, fmt.Errorf("listing nodepools, %w", err)
	}
	if np, pending := c.instanceTypes.Pending(nodePools); pending {
		log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).V(1).Info("waiting for the nodepool's instance types")
		return reconciler.Result{}, nil
	}

	// A deletion mark that no command in the queue holds, left by a command that failed to clear it, would keep the node
	// out of every decision and counted as disrupting, so it's cleared first, and the taint and condition below with it.
	if err := c.queue.unmarkUnqueued(launchedNodeClaims(c.nodeClaims)); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, fmt.Errorf("unmarking nodeclaims, %w", err)
	}
	// Karpenter taints nodes with a karpenter.sh/disruption taint as part of the disruption process while it progresses in memory.
	// If Karpenter restarts or fails with an error during a disruption action, some nodes can be left tainted.
	// Idempotently remove this taint from candidates that are not in the orchestration queue before continuing.
	// Reboot bypasses the queue, so preserve its DisruptionReason during drain.
	outdatedNodes := lo.Reject(launchedNodeClaims(c.nodeClaims), func(e karpentercluster.NodeClaimEntry, _ int) bool {
		return c.queue.HasNode(e) || karpentercluster.ViewOfNodeClaim(e).Deleting() || karpentercluster.ViewOfNodeClaim(e).RebootInProgress()
	})
	// Only the nodes whose entries still carry the taint or the condition are read from and patched through the client:
	// a node whose entry lags its write is cleaned up on a later pass.
	tainted := lo.Filter(outdatedNodes, func(e karpentercluster.NodeClaimEntry, _ int) bool {
		node := karpentercluster.ViewOfNodeClaim(e).Node()
		return node != nil && lo.ContainsBy(node.Spec.Taints, func(t corev1.Taint) bool { return t.MatchTaint(&v1.DisruptedNoScheduleTaint) })
	})
	conditioned := lo.Filter(outdatedNodes, func(e karpentercluster.NodeClaimEntry, _ int) bool {
		return e.Object.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeDisruptionReason) != nil
	})
	if err := RequireNoScheduleTaint(ctx, c.kubeClient, false, tainted...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("removing taint from nodes, %w", err), "taint", pretty.Taint(v1.DisruptedNoScheduleTaint))
	}
	if err := ClearNodeClaimsCondition(ctx, c.kubeClient, c.clock, v1.ConditionTypeDisruptionReason, conditioned...); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, serrors.Wrap(fmt.Errorf("removing condition from nodeclaims, %w", err), "condition", v1.ConditionTypeDisruptionReason)
	}
	// PredictionStoreHydrated waits for the store to hydrate, and returns false only once ctx is done.
	if options.FromContext(ctx).FeatureGates.PredictionEnabled && !c.provisioner.PredictionStoreHydrated(ctx) {
		return reconciler.Result{}, nil
	}

	if err := resetUndriftedNodePoolBackoffs(ctx, c.queue.backoff); err != nil {
		if errors.IsConflict(err) {
			return reconciler.Result{Requeue: true}, nil
		}
		return reconciler.Result{}, fmt.Errorf("resetting drift back-off, %w", err)
	}

	// Attempt different disruption methods. We'll only let one method perform an action
	for _, m := range c.methods {
		c.recordRun(fmt.Sprintf("%T", m))
		success, err := c.disrupt(ctx, m)
		if err != nil {
			if errors.IsConflict(err) {
				return reconciler.Result{Requeue: true}, nil
			}
			return reconciler.Result{}, serrors.Wrap(fmt.Errorf("disrupting, %w", err), "reason", strings.ToLower(string(m.Reason())))
		}
		// A command marks its candidates for deletion, or hands a reboot off with the Rebooting condition, which wakes the
		// next pass.
		if success {
			return reconciler.Result{}, nil
		}
	}

	// All methods did nothing, so wait for a change, or for the revalidation period
	return reconciler.Result{RequeueAfter: revalidationPeriod}, nil //storelint:poll PodDisruptionBudgets and VPA predictions, which no store holds, and budget schedules, tolerations and durations
}

func (c *Controller) disrupt(ctx context.Context, disruption Method) (bool, error) {
	defer metrics.Measure(EvaluationDurationSeconds, map[string]string{
		metrics.ReasonLabel:    strings.ToLower(string(disruption.Reason())),
		ConsolidationTypeLabel: disruption.ConsolidationType(),
	})()
	candidates, nodePoolTotals, err := GetCandidatesWithTotals(ctx, c.nodeClaims, c.podsByNode, c.instanceTypes, c.kubeClient,
		c.recorder, c.clock, c.cloudProvider, disruption.ShouldDisrupt, disruption.Class(), c.queue, c.nodePools)
	if err != nil {
		return false, fmt.Errorf("determining candidates, %w", err)
	}
	EligibleNodes.Set(float64(len(candidates)), map[string]string{
		metrics.ReasonLabel: strings.ToLower(string(disruption.Reason())),
	})

	// If there are no candidates, move to the next disruption
	if len(candidates) == 0 {
		return false, nil
	}
	// Pass precomputed NodePool totals to consolidation methods for balanced scoring
	if setter, ok := disruption.(NodePoolTotalsSetter); ok {
		setter.SetNodePoolTotals(nodePoolTotals)
	}
	disruptionBudgetMapping, err := BuildDisruptionBudgetMapping(ctx, c.nodePools, c.clock, c.kubeClient, c.cloudProvider, c.recorder, disruption.Reason())
	if err != nil {
		return false, fmt.Errorf("building disruption budgets, %w", err)
	}
	// Determine the disruption action
	cmds, err := disruption.ComputeCommands(ctx, disruptionBudgetMapping, candidates...)
	if err != nil {
		// A method may have reserved for commands it returns with its error; nothing will start them.
		for i := range cmds {
			releaseReservations(&cmds[i])
		}
		return false, fmt.Errorf("computing disruption decision, %w", err)
	}
	cmds = lo.Filter(cmds, func(c Command, _ int) bool {
		if c.Decision() == NoOpDecision {
			releaseReservations(&c)
			return false
		}
		return true
	})
	if len(cmds) == 0 {
		return false, nil
	}

	errs := make([]error, len(cmds))
	attempted := make([]bool, len(cmds))
	// ParallelizeUntil skips the commands it hadn't started once ctx is done, so nothing will start them.
	defer func() {
		for i := range cmds {
			if !attempted[i] {
				releaseReservations(&cmds[i])
			}
		}
	}()
	workqueue.ParallelizeUntil(ctx, len(cmds), len(cmds), func(i int) {
		attempted[i] = true
		cmd := cmds[i]

		// Assign common fields
		cmd.CreationTimestamp = c.clock.Now()
		cmd.ID = uuid.New()
		cmd.Method = disruption

		// Attempt to disrupt
		if err := c.queue.StartCommand(ctx, &cmd); err != nil {
			errs[i] = fmt.Errorf("disrupting candidates, %w", err)
		}
	})
	if err = multierr.Combine(errs...); err != nil {
		return false, fmt.Errorf("disrupting candidates, %w", err)
	}
	return true, nil
}

func (c *Controller) recordRun(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastRun[s] = c.clock.Now()
}

func (c *Controller) logAbnormalRuns(ctx context.Context) {
	const AbnormalTimeLimit = 15 * time.Minute
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, runTime := range c.lastRun {
		if timeSince := c.clock.Since(runTime); timeSince > AbnormalTimeLimit {
			log.FromContext(ctx).V(1).Info("abnormal time between runs", "name", name, "time_since", timeSince)
		}
	}
}

// logInvalidBudgets will log if there are any invalid schedules detected
func (c *Controller) logInvalidBudgets(ctx context.Context) {
	nps, err := nodepoolutils.ListManaged(ctx, c.kubeClient, c.cloudProvider)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed listing nodepools")
		return
	}
	var buf bytes.Buffer
	for _, np := range nps {
		// Use a dummy value of 100 since we only care if this errors.
		for _, method := range c.methods {
			if _, err := np.GetAllowedDisruptionsByReason(c.clock, 100, method.Reason()); err != nil {
				fmt.Fprintf(&buf, "invalid disruption budgets in nodepool %s, %s", np.Name, err)
				break // Prevent duplicate error message
			}
		}
	}
	if buf.Len() > 0 {
		log.FromContext(ctx).Error(stderrors.New(buf.String()), "detected disruption budget errors")
	}
}
