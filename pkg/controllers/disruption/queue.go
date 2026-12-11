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
	stderrors "errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/writer"

	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

const (
	queueBaseDelay          = 1 * time.Second
	queueMaxDelay           = 10 * time.Second
	minRetryDuration        = 10 * time.Minute
	maxRetryDuration        = 1 * time.Hour
	maxConcurrentReconciles = 100
	retryDurationScale      = 80 * time.Millisecond
)

type UnrecoverableError struct {
	error
}

func NewUnrecoverableError(err error) *UnrecoverableError {
	return &UnrecoverableError{error: err}
}

func IsUnrecoverableError(err error) bool {
	if err == nil {
		return false
	}
	var unrecoverableError *UnrecoverableError
	return stderrors.As(err, &unrecoverableError)
}

func (q *Queue) GetMaxRetryDuration() time.Duration {
	q.RLock()
	numCommands := len(q.NodeClaimToCommand)
	q.RUnlock()
	retryDuration := retryDurationScale * time.Duration(numCommands)
	return lo.Clamp(retryDuration, minRetryDuration, maxRetryDuration)
}

type Queue struct {
	sync.RWMutex
	NodeClaimToCommand map[string]*Command // NodeClaim name -> command, maps a candidate to its command
	source             chan event.TypedGenericEvent[*v1.NodeClaim]
	kubeClient         writer.Client
	recorder           events.Recorder
	nodeClaims         *clusternodeclaim.Store
	nodes              clusternode.Reader
	nodePools          *nodepool.Store
	clock              clock.Clock
	provisioner        *provisioning.Provisioner
	// deletion is the handle of the deletion marks, which the queue holds while a command disrupts its candidates, and
	// repair holds a reboot's budget with. Register claims it.
	deletion *nodepool.Deletion
	// replicas is the handle of what's held against the NodePools' NodeClaims counts, which repair and static drift
	// reserve their replacements against.
	replicas *nodepool.Replicas
	// backoff is the NodePools' drift back-off, which the queue records each drift command's outcome in. Register binds
	// it to the holds it claims.
	backoff *DriftBackoff
}

// NewQueue creates a queue that will asynchronously orchestrate disruption commands, marking their candidates on
// nodeClaims for deletion and holding their budgets on nodePools, and recording drift outcomes in backoff. It taints
// the candidates' Nodes, read from nodes. Repair and static drift reserve their replacements through replicas.
func NewQueue(kubeClient writer.Client, recorder events.Recorder, nodeClaims *clusternodeclaim.Store, nodes clusternode.Reader, nodePools *nodepool.Store,
	clock clock.Clock, provisioner *provisioning.Provisioner, replicas *nodepool.Replicas, backoff *DriftBackoff,
) *Queue {
	queue := &Queue{
		// nolint:staticcheck
		// We need to implement a deprecated interface since Command currently doesn't implement "comparable"
		source:             make(chan event.TypedGenericEvent[*v1.NodeClaim], 10000),
		NodeClaimToCommand: map[string]*Command{},
		kubeClient:         kubeClient,
		recorder:           recorder,
		nodeClaims:         nodeClaims,
		nodes:              nodes,
		nodePools:          nodePools,
		clock:              clock,
		provisioner:        provisioner,
		replicas:           replicas,
		backoff:            backoff,
	}
	return queue
}

func (q *Queue) Name() string {
	return "disruption.queue"
}

// Register claims the deletion marks, the disruption budgets and the drift back-offs the queue holds, and starts it.
func (q *Queue) Register(ctx context.Context, m manager.Manager) error {
	marks := clusternodeclaim.NewMarks(clusternodeclaim.Fields.Deleting.Holds(q.nodeClaims))
	q.deletion = nodepool.NewDeletion(q.clock, q.nodeClaims.Reader, marks, nodepool.Fields.Disruption.Holds(q.nodePools))
	q.backoff.bind(nodepool.Fields.DriftBackoff.Holds(q.nodePools), nodepool.Fields.DriftWindow.Holds(q.nodePools))
	return controllerruntime.NewControllerManagedBy(m).
		Named(q.Name()).
		WatchesRawSource(source.Channel(q.source, &handler.TypedEnqueueRequestForObject[*v1.NodeClaim]{})).
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedMaxOfRateLimiter[reconcile.Request](
				workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](queueBaseDelay, queueMaxDelay),
				&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(100), 1000)},
			),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 100, 1000),
		}).
		Complete(q)
}

// Reconcile runs the command of the candidate NodeClaim the request names, while the NodeClaim store holds it.
func (q *Queue) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, q.Name())
	if _, ok := q.nodeClaims.Get(req.Name, client.UnsafeDisableDeepCopy); !ok {
		return reconcile.Result{}, nil
	}
	q.RLock()
	cmd, exists := q.NodeClaimToCommand[req.Name]
	q.RUnlock()
	if !exists {
		log.FromContext(ctx).Error(fmt.Errorf("no command found"), "")
		return reconcile.Result{}, nil
	}
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(cmd.LogValues()...))

	if err := q.waitOrTerminate(ctx, cmd); err != nil {
		// If recoverable, re-queue and try again.
		if !IsUnrecoverableError(err) {
			return reconcile.Result{RequeueAfter: queueBaseDelay}, nil //statelint:deadline retry backoff for a failed command
		}
		// If the command failed, bail on the action.
		// 1. Emit metrics for launch failures
		// 2. Ensure cluster state no longer thinks these nodes are deleting
		// 3. Remove it from the Queue's internal data structure
		failedLaunches := lo.Filter(cmd.Replacements, func(r *Replacement, _ int) bool {
			return !r.Initialized
		})
		DisruptionQueueFailuresTotal.Add(float64(len(failedLaunches)), map[string]string{
			decisionLabel:          string(cmd.Decision()),
			metrics.ReasonLabel:    strings.ToLower(string(cmd.Reason())),
			ConsolidationTypeLabel: cmd.ConsolidationType(),
		})
		entries := lo.Map(cmd.Candidates, func(c *Candidate, _ int) clusternodeclaim.Entry { return c.Entry })
		multiErr := multierr.Combine(err, RequireNoScheduleTaint(ctx, q.kubeClient, q.nodes, false, entries...))
		multiErr = multierr.Combine(multiErr, ClearNodeClaimsCondition(ctx, q.kubeClient, q.nodeClaims.Reader, q.clock, v1.ConditionTypeDisruptionReason, entries...))
		// Log the error
		log.FromContext(ctx).Error(multiErr, "failed terminating nodes while executing a disruption command")
	} else {
		log.FromContext(ctx).V(1).Info("command succeeded")
		cmd.Succeeded = true
	}
	// Record the outcome against per-NodePool drift back-off. A successful drift replacement
	// resets the pool; an unrecoverable failure (ICE, timeout) arms/escalates its back-off.
	if cmd.Reason() == v1.DisruptionReasonDrifted {
		q.observeDriftOutcome(ctx, cmd, cmd.Succeeded)
	}
	q.CompleteCommand(cmd)
	return reconcile.Result{}, nil
}

// observeDriftOutcome updates the per-NodePool drift back-off tracker for a completed drift
// command. Per the single-NodePool-per-command invariant, the key is the command's candidate
// NodePool.
func (q *Queue) observeDriftOutcome(ctx context.Context, cmd *Command, succeeded bool) {
	if !options.FromContext(ctx).FeatureGates.NodePoolDriftBackoff || q.backoff == nil {
		return
	}
	if len(cmd.Candidates) == 0 || cmd.Candidates[0].NodePool == nil {
		panic(fmt.Sprintf("drift command %s has no candidate NodePool", cmd.ID))
	}
	nodePool := cmd.Candidates[0].NodePool
	if succeeded {
		// A delete-only drift command can succeed by placing pods on existing capacity, which
		// doesn't demonstrate that replacement capacity has recovered.
		if len(cmd.Replacements) > 0 {
			q.backoff.Reset(nodePool.Name)
		}
		return
	}
	backedOff, err := q.backoff.Fail(nodePool, cmd.CreationTimestamp)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed backing off drift disruption for nodepool", "NodePool", klog.KObj(nodePool))
	}
	if !backedOff {
		return
	}
	DriftBackoffsTotal.Inc(map[string]string{metrics.NodePoolLabel: nodePool.Name})
	level, until, _ := q.backoff.Get(nodePool)
	log.FromContext(ctx).V(1).Info("backing off drift disruption for nodepool", "NodePool", klog.KObj(nodePool), "level", level, "until", until)
}

// waitOrTerminate will wait until launched nodeclaims are ready.
// Once the replacements are ready, it will terminate the candidates.
func (q *Queue) waitOrTerminate(ctx context.Context, cmd *Command) (err error) {
	// We use the number of commands in the queue as a proxy for cloud provider traffic.
	// As the number of commands increase, we expect more delays and scale the retry duration accordingly.
	retryDuration := q.GetMaxRetryDuration()
	// Wrap an error in an unrecoverable error if it timed out
	defer func() {
		if q.clock.Since(cmd.CreationTimestamp) > retryDuration {
			err = NewUnrecoverableError(serrors.Wrap(fmt.Errorf("command reached timeout, %w", err), "duration", q.clock.Since(cmd.CreationTimestamp)))
		}
	}()
	waitErrs := make([]error, len(cmd.Replacements))
	for i := range cmd.Replacements {
		// If we know the node claim is Initialized, no need to check again.
		if cmd.Replacements[i].Initialized {
			continue
		}
		// The queue created the replacement through the overlay, so the store holds it from then on. A replacement the
		// store no longer holds was deleted, after an ICE error or its Node's initializationTTL expired: the error is
		// unrecoverable, so don't requeue. The NodeClaim is the store's, so its conditions are read as observed.
		e, ok := q.nodeClaims.Get(cmd.Replacements[i].Name)
		if !ok {
			return NewUnrecoverableError(serrors.Wrap(fmt.Errorf("replacement was deleted"), "NodeClaim", klog.KRef("", cmd.Replacements[i].Name)))
		}
		nodeClaim := e.Object
		// We emitted this event when disruption was blocked on launching/termination.
		// This does not block other forms of deprovisioning, but we should still emit this.
		q.recorder.Publish(disruptionevents.Launching(nodeClaim, string(cmd.Reason())))
		initializedStatus := nodeClaim.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeInitialized)
		if !initializedStatus.IsTrue() {
			q.recorder.Publish(disruptionevents.WaitingOnReadiness(nodeClaim))
			waitErrs[i] = serrors.Wrap(fmt.Errorf("nodeclaim not initialized"), "NodeClaim", klog.KRef("", nodeClaim.Name))
			continue
		}
		cmd.Replacements[i].Initialized = true
	}
	// If we have any errors, don't continue
	if err := multierr.Combine(waitErrs...); err != nil {
		return fmt.Errorf("waiting for replacement initialization, %w", err)
	}

	// All replacements have been provisioned.
	// All we need to do now is get a successful delete call for each node claim,
	// then the termination controller will handle the eventual deletion of the nodes.
	errs := make([]error, len(cmd.Candidates))
	workqueue.ParallelizeUntil(ctx, len(cmd.Candidates), len(cmd.Candidates), func(i int) {
		// A candidate may carry an explicit drain bound (repair sets one). After any required replacements are ready,
		// stamp the absolute termination deadline immediately before requesting deletion so replacement-launch latency
		// doesn't erode the grace window. The candidate bound may tighten an existing deadline but never extend it.
		if tgp := cmd.Candidates[i].TerminationGracePeriod; tgp != nil {
			deadline := q.clock.Now().Add(*tgp)
			if err := retry.OnError(retry.DefaultBackoff, errors.IsConflict, func() error {
				// A copy of the store's NodeClaim, which the patch writes into.
				e, ok := q.nodeClaims.Get(cmd.Candidates[i].NodeClaim.Name)
				if !ok {
					return nil
				}
				stored := e.Object.DeepCopy()
				if err := nodeclaimutils.TightenTerminationTimestampAnnotation(ctx, q.kubeClient, stored, deadline); err != nil {
					return err
				}
				cmd.Candidates[i].NodeClaim = stored
				return nil
			}); err != nil {
				errs[i] = err
				return
			}
		}
		if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
			// The client writes the response into the NodeClaim it deletes, and the candidate's NodeClaim is the store's
			// own object, which it shares with the cache.
			return q.kubeClient.Delete(ctx, cmd.Candidates[i].NodeClaim.DeepCopy())
		}); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
		q.recorder.Publish(disruptionevents.Terminating(cmd.Candidates[i].Node, cmd.Candidates[i].NodeClaim, string(cmd.Reason()), cmd.TerminateFirstReason.Explanation())...)
		recordCandidateDisrupted(cmd, cmd.Candidates[i])
	})
	// If there were any deletion failures, we should requeue.
	// In the case where we requeue, but the timeout for the command is reached, we'll mark this as a failure.
	return multierr.Combine(errs...)
}

// recordCandidateDisrupted records the per-NodeClaim and per-pod disruption metrics for a candidate the command is
// disrupting.
func recordCandidateDisrupted(cmd *Command, candidate *Candidate) {
	// Drift also flows through this queue, so only report a policy for consolidation.
	consolidationPolicy := ""
	if cmd.ConsolidationType() != "" {
		consolidationPolicy = pretty.ToSnakeCase(string(candidate.NodePool.Spec.Disruption.ConsolidationPolicy))
	}
	labels := map[string]string{
		metrics.ReasonLabel:              strings.ToLower(string(cmd.Reason())),
		metrics.NodePoolLabel:            candidate.NodeClaim.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:        candidate.NodeClaim.Labels[v1.CapacityTypeLabelKey],
		metrics.ConsolidationPolicyLabel: consolidationPolicy,
		metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(candidate.NodeClaim),
	}
	metrics.NodeClaimsDisruptedTotal.Inc(labels)
	metrics.PodsDisruptionInitiatedTotal.Add(float64(len(candidate.reschedulablePods)), labels)
	// Repair records the policy result on the candidate; emit the per-condition/per-image unhealthy-disrupted metric
	// when the disruption is carried out, not at command production, so an abandoned command doesn't over-count.
	if condition := candidate.RepairPolicyResult.Condition; cmd.Reason() == v1.DisruptionReasonUnhealthy && condition != "" {
		// Termination mode reflects the drain bound repair actually applied (candidate.TerminationGracePeriod),
		// not the NodeClaim's own Spec.TGP — a forceful (0) or bounded policy overrides it. nil means repair
		// inherited the NodeClaim's mode.
		mode := nodeclaimutils.DisruptionTerminationMode(candidate.NodeClaim)
		if tgp := candidate.TerminationGracePeriod; tgp != nil {
			mode = lo.Ternary(*tgp <= 0, metrics.TerminationModeForceful, metrics.TerminationModeEventual)
		}
		NodeClaimsUnhealthyDisruptedTotal.Inc(map[string]string{
			conditionLabel:               pretty.ToSnakeCase(string(condition)),
			metrics.NodePoolLabel:        candidate.NodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.CapacityTypeLabel:    candidate.NodeClaim.Labels[v1.CapacityTypeLabelKey],
			imageIDLabel:                 candidate.NodeClaim.Status.ImageID,
			metrics.TerminationModeLabel: mode,
		})
	}
}

// markDisrupted taints the node and adds the Disrupted condition to the NodeClaim for a candidate that is about to be disrupted
func (q *Queue) markDisrupted(ctx context.Context, cmd *Command) ([]*Candidate, error) {
	errs := make([]error, len(cmd.Candidates))
	workqueue.ParallelizeUntil(ctx, len(cmd.Candidates), len(cmd.Candidates), func(i int) {
		if err := RequireNoScheduleTaint(ctx, q.kubeClient, q.nodes, true, cmd.Candidates[i].Entry); err != nil {
			errs[i] = serrors.Wrap(fmt.Errorf("tainting nodes, %w", err), "taint", pretty.Taint(v1.DisruptedNoScheduleTaint))
			return
		}
		// Refresh the NodeClaim before updating its status: a copy of the store's, which the patch writes into.
		if err := retry.OnError(retry.DefaultBackoff, func(err error) bool { return client.IgnoreNotFound(err) != nil }, func() error {
			e, ok := q.nodeClaims.Get(cmd.Candidates[i].NodeClaim.Name)
			if !ok {
				return nil
			}
			nodeClaim := e.Object.DeepCopy()
			stored := nodeClaim.DeepCopy()
			nodeClaim.StatusConditions(status.WithClock(q.clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(cmd.Reason()), string(cmd.Reason()))
			// The merge patch replaces the whole conditions list, so it's locked to the version it read: a condition
			// written meanwhile conflicts, and the retry reads it and writes both.
			return q.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{}))
		}); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
	})
	var markedCandidates []*Candidate
	for i := range errs {
		if errs[i] != nil {
			continue
		}
		markedCandidates = append(markedCandidates, cmd.Candidates[i])
	}
	return markedCandidates, multierr.Combine(errs...)
}

// createReplacementNodeClaims creates replacement NodeClaims
func (q *Queue) createReplacementNodeClaims(ctx context.Context, cmd *Command) error {
	nodeClaimNames, err := q.provisioner.CreateNodeClaims(ctx, lo.Map(cmd.Replacements, func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim }), provisioning.WithReason(strings.ToLower(string(cmd.Reason()))))
	if err != nil {
		return err
	}
	if len(nodeClaimNames) != len(cmd.Replacements) {
		// shouldn't ever occur since a partially failed CreateNodeClaims should return an error
		return serrors.Wrap(fmt.Errorf("expected replacement count did not equal actual replacement count"), "expected-count", len(cmd.Replacements), "actual-count", len(nodeClaimNames))
	}
	for i, name := range nodeClaimNames {
		cmd.Replacements[i].Name = name
	}
	return nil
}

// StartCommand will do the following:
// 1. Taint candidate nodes
// 2. Spin up replacement nodes
// 3. Add Command to the queue to wait to delete the candidates.
func (q *Queue) StartCommand(ctx context.Context, cmd *Command) error {
	queueOwnsReservations := true
	defer func() {
		if queueOwnsReservations {
			releaseReservations(cmd)
		}
	}()
	// First check if we can add the command.
	if q.HasAny(candidateNodeClaims(cmd)...) {
		return fmt.Errorf("candidate is being disrupted")
	}

	log.FromContext(ctx).WithValues(append([]any{
		"command", cmd.String(),
	}, cmd.LogValues()...)...).Info("disrupting node(s)")

	// Reboot is already handed off to its controller, so only record metrics here.
	if cmd.Decision() == RebootDecision {
		for _, candidate := range cmd.Candidates {
			recordCandidateDisrupted(cmd, candidate)
		}
		q.recordDecisionPerformed(cmd)
		return nil
	}

	// Hold each candidate's disruption against its NodePool's budget before writing anything, so two decisions can't both
	// spend a budget's last disruption, and a refusal leaves nothing to unwind. The holds are the queue's until the
	// command completes; every way out of StartCommand that doesn't queue a candidate releases its hold.
	reserved, err := q.reserveDisruptions(cmd)
	if err != nil {
		return serrors.Wrap(err, "command-id", cmd.ID)
	}
	queued := false
	defer func() {
		for _, c := range reserved {
			if !queued || !slices.Contains(cmd.Candidates, c) {
				c.disruption.Release()
			}
		}
	}()

	// Reserve the replacements' place against their NodePools' limits before marking the candidates, so a replacement
	// that doesn't fit leaves nothing to unwind. The candidates count until they're marked, and stop counting before
	// the replacements launch, so they're credited.
	if err := q.provisioner.ReserveLimits(ctx, lo.Map(cmd.Replacements, func(r *Replacement, _ int) *pscheduling.NodeClaim { return r.NodeClaim }),
		candidateNodeClaims(cmd)); err != nil {
		// A replacement that doesn't fit its NodePool's limits can't launch, so drift backs off as it does for a failed
		// launch. CapacityQuotas that haven't synced yet are no limit, and the next pass retries.
		if cmd.Reason() == v1.DisruptionReasonDrifted && !stderrors.Is(err, provisioning.ErrCapacityQuotasNotSynced) {
			q.observeDriftOutcome(ctx, cmd, false)
		}
		return serrors.Wrap(fmt.Errorf("reserving replacements against limits, %w", err), "command-id", cmd.ID)
	}

	// Cordon the old nodes before we launch the replacements to prevent new pods from scheduling to the old nodes
	markedCandidates, markDisruptedErr := q.markDisrupted(ctx, cmd)
	// If we get a failure marking some nodes as disrupted, if we are launching replacements, we shouldn't continue
	// with disrupting the candidates. If it's just a delete operation, we can proceed
	if markDisruptedErr != nil && (len(cmd.Replacements) > 0 || len(markedCandidates) == 0) {
		return serrors.Wrap(fmt.Errorf("marking disrupted, %w", markDisruptedErr), "command-id", cmd.ID)
	}

	// Update the command to only consider the successfully MarkDisrupted candidates
	cmd.Candidates = markedCandidates

	// From this point onward the provisioner binds or releases the replacements' reservations.
	queueOwnsReservations = false
	if err := q.createReplacementNodeClaims(ctx, cmd); err != nil {
		// If we failed to launch the replacement, don't disrupt.  If this is some permanent failure,
		// we don't want to disrupt workloads with no way to provision new nodes for them.
		// The command never enters the queue, so no success/failure will be observed later; arm
		// drift back-off here so a launch failure is treated like any other unrecoverable failure.
		if cmd.Reason() == v1.DisruptionReasonDrifted {
			q.observeDriftOutcome(ctx, cmd, false)
		}
		return serrors.Wrap(fmt.Errorf("launching replacement nodeclaim, %w", err), "command-id", cmd.ID)
	}
	// IMPORTANT
	// We must MarkForDeletion AFTER we launch the replacements and not before
	// The reason for this is to avoid producing double-launches
	// If we MarkForDeletion before we create replacements, it's possible for the provisioner
	// to recognize that it needs to launch capacity for terminating pods, causing us to launch
	// capacity for these pods twice instead of just once
	// A candidate nominated for a pending pod since the command was computed, or gone, is refused its mark, under the
	// NodeClaim store's lock, and releases its budget, unless the candidate was never checked for a nomination: repair
	// disrupts an uninitialized node pods wait for (Candidate.nominationUnchecked). A command with replacements fails,
	// since the replacements were launched for every candidate's pods; the replacements stay, and no command tracks
	// them, so they're logged for an operator to find. One without replacements goes on without the refused candidates.
	// Either way, the disruption controller's next pass clears the taint and condition of each candidate no command
	// holds.
	marked := lo.Filter(cmd.Candidates, func(c *Candidate, _ int) bool { return c.disruption.Mark(!c.nominationUnchecked) })
	if len(marked) < len(cmd.Candidates) {
		if len(cmd.Replacements) > 0 || len(marked) == 0 {
			log.FromContext(ctx).Error(fmt.Errorf("candidate refused its deletion mark"), "launched replacements for a command that failed to mark its candidates for deletion", "command-id", cmd.ID,
				"NodeClaims", lo.Map(cmd.Replacements, func(r *Replacement, _ int) klog.ObjectRef { return klog.KRef("", r.Name) }))
			return serrors.Wrap(fmt.Errorf("marking candidates for deletion, a candidate was nominated for a pending pod or is gone"), "command-id", cmd.ID)
		}
		cmd.Candidates = marked
	}

	// Nominate each node for scheduling and emit pod nomination events
	// We emit all nominations before we exit the disruption loop as
	// we want to ensure that nodes that are nominated are respected in the subsequent
	// disruption reconciliation. This is essential in correctly modeling multiple
	// disruption commands in parallel.
	// This will only nominate nodes for 2 * batchingWindow. Once the candidates are
	// tainted with the Karpenter taint, the provisioning controller will continue
	// to do scheduling simulations and nominate the pods on the candidate nodes until
	// the node is cleaned up.
	q.provisioner.RecordResults(log.IntoContext(ctx, operatorlogging.NopLogger), q.recorder, cmd.Results)

	q.Lock()
	for _, c := range cmd.Candidates {
		q.NodeClaimToCommand[c.NodeClaim.Name] = cmd
	}
	// IMPORTANT
	// We are adding the first nodeclaim in the list of candidates into the reconciliation queue
	// This invariant SHOULD NOT be relied on anywhere else besides within this file.
	q.source <- event.TypedGenericEvent[*v1.NodeClaim]{Object: cmd.Candidates[0].NodeClaim}
	q.Unlock()

	queued = true
	// An action is only performed and pods/nodes are only disrupted after a successful add to the queue
	q.recordDecisionPerformed(cmd)
	return nil
}

// reserveDisruptions holds each of the command's candidates' disruption against its NodePool's budget for the command's
// reason, in turn, and returns the candidates it holds for. If one is refused, it releases what it held and returns an
// error. A hold lasts at most maxRetryDuration, the longest a command waits for its replacements.
func (q *Queue) reserveDisruptions(cmd *Command) ([]*Candidate, error) {
	allows := budgetAllows(q.clock, cmd.Reason())
	for i, c := range cmd.Candidates {
		hold, ok := q.deletion.Reserve(c.NodeClaim.Name, maxRetryDuration, allows)
		if !ok {
			for _, held := range cmd.Candidates[:i] {
				held.disruption.Release()
			}
			return nil, serrors.Wrap(fmt.Errorf("holding candidate's disruption, its nodepool's disruption budget is exhausted or the nodeclaim is gone"),
				"NodeClaim", klog.KObj(c.NodeClaim), "NodePool", klog.KObj(c.NodePool))
		}
		c.disruption = hold
	}
	return slices.Clone(cmd.Candidates), nil
}

func (q *Queue) recordDecisionPerformed(cmd *Command) {
	nodePools := lo.Uniq(lo.Map(cmd.Candidates, func(c *Candidate, _ int) string {
		return c.NodePool.Name
	}))
	for _, nodePool := range nodePools {
		NodepoolDecisionsPerformed.Inc(map[string]string{
			metrics.NodePoolLabel:  nodePool,
			decisionLabel:          string(cmd.Decision()),
			metrics.ReasonLabel:    strings.ToLower(string(cmd.Reason())),
			ConsolidationTypeLabel: cmd.ConsolidationType(),
		})
		if cmd.TerminateFirstReason != "" {
			TerminateFirstDecisionsTotal.Inc(map[string]string{
				metrics.NodePoolLabel:     nodePool,
				metrics.ReasonLabel:       strings.ToLower(string(cmd.Reason())),
				terminateFirstReasonLabel: string(cmd.TerminateFirstReason),
			})
		}
	}
	DecisionsPerformedTotal.Inc(map[string]string{
		decisionLabel:          string(cmd.Decision()),
		metrics.ReasonLabel:    strings.ToLower(string(cmd.Reason())),
		ConsolidationTypeLabel: cmd.ConsolidationType(),
	})
}

// releaseReservations releases the reservations of a command's replacements, for a command that won't create them.
func releaseReservations(cmd *Command) {
	for _, replacement := range cmd.Replacements {
		if replacement.Reservation != nil {
			replacement.Reservation.Release()
		}
	}
}

// candidateNodeClaims returns the names of the command's candidates' NodeClaims, which key the holds on them.
func candidateNodeClaims(cmd *Command) []string {
	return lo.Map(cmd.Candidates, func(c *Candidate, _ int) string { return c.NodeClaim.Name })
}

// HasAny checks to see if the candidate, by its NodeClaim's name, is part of an currently executing command.
// HasNode returns whether a command in the queue is disrupting the node. Commands are keyed by NodeClaim name, so a node
// without a NodeClaim is in none.
func (q *Queue) HasNode(node clusternodeclaim.Entry) bool {
	return q.HasAny(node.Object.Name)
}

func (q *Queue) HasAny(nodeClaimNames ...string) bool {
	q.RLock()
	defer q.RUnlock()

	// If the mapping has at least one of the candidates' NodeClaims, return true.
	for _, name := range nodeClaimNames {
		if _, exists := q.NodeClaimToCommand[name]; exists {
			return true
		}
	}
	return false
}

// CompleteCommand fully clears the queue of all references of a hash/command
func (q *Queue) CompleteCommand(cmd *Command) {
	if !cmd.Succeeded {
		for _, c := range cmd.Candidates {
			c.disruption.Release()
		}
	}
	// Remove all candidates linked to the command
	q.Lock()
	defer q.Unlock()
	for _, c := range cmd.Candidates {
		delete(q.NodeClaimToCommand, c.NodeClaim.Name)
	}
}

func (q *Queue) IsEmpty() bool {
	q.RLock()
	defer q.RUnlock()
	return len(q.NodeClaimToCommand) == 0
}
