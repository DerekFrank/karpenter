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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	operatorlogging "sigs.k8s.io/karpenter/pkg/operator/logging"
	pkgscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
)

var errCandidateDeleting = fmt.Errorf("candidate is deleting")

// SimulationOptions configures disruption-specific scheduling behavior.
type SimulationOptions struct {
	// IncludeBlockedCandidatePods includes candidate pods even when they cannot currently be evicted.
	IncludeBlockedCandidatePods bool
}

// SimulateScheduling determines whether candidate workloads can be rescheduled after disruption.
func SimulateScheduling(ctx context.Context, kubeClient client.Client, provisioner *provisioning.Provisioner, clk clock.Clock, recorder events.Recorder,
	schedulerOpts []scheduling.Options, simulationOpts SimulationOptions, candidates ...*Candidate,
) (scheduling.Results, error) {
	candidateKeys := sets.New(lo.Map(candidates, func(t *Candidate, i int) karpentercluster.NodeKey { return t.Key() })...)
	// The cluster's capacity, as the provisioner schedules onto it.
	activeNodes, deletingNodes := provisioner.ExistingNodes()
	remainingNodes := lo.Filter(activeNodes, func(n karpentercluster.NodeView, _ int) bool {
		return !candidateKeys.Has(n.Key())
	})

	// We do one final check to ensure that the node that we are attempting to consolidate isn't
	// already handled for deletion by some other controller. This could happen if the node was marked for deletion
	// between returning the candidates and getting the remainingNodes above
	if _, ok := lo.Find(deletingNodes, func(n karpentercluster.NodeView) bool {
		return candidateKeys.Has(n.Key())
	}); ok {
		return scheduling.Results{}, errCandidateDeleting
	}

	pods := provisioner.GetPendingPods(ctx)

	// candidatePods are the pods on consolidation candidate nodes that we will reschedule. Their UIDs feed
	// deletingPodUIDs below so the DRA allocator frees the devices they hold and re-allocates their claims onto the
	// replacement capacity, mirroring how pods on already-deleting nodes are treated.
	var candidatePods []*corev1.Pod
	if simulationOpts.IncludeBlockedCandidatePods {
		candidatePods = lo.FlatMap(candidates, func(candidate *Candidate, _ int) []*corev1.Pod {
			return candidate.reschedulablePods
		})
	} else {
		// Don't provision capacity for pods which will not get evicted due to fully blocking PDBs.
		// Since Karpenter doesn't know when these pods will be successfully evicted, spinning up capacity until
		// these pods are evicted is wasteful. Repair opts out because its bounded drain owns when those pods leave,
		// while replacement planning must still account for their demand.
		pdbs, err := pdb.NewLimits(ctx, kubeClient)
		if err != nil {
			return scheduling.Results{}, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
		}
		candidatePods = lo.FlatMap(candidates, func(candidate *Candidate, _ int) []*corev1.Pod {
			return lo.Filter(candidate.reschedulablePods, func(p *corev1.Pod, _ int) bool {
				return pdbs.IsCurrentlyReschedulable(p, clk, recorder)
			})
		})
	}
	pods = append(pods, candidatePods...)

	deletingNodePods, err := provisioner.CurrentlyReschedulablePods(ctx, deletingNodes...)
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("failed to get pods from deleting nodes, %w", err)
	}
	pods = append(pods, deletingNodePods...)

	var opts []scheduling.Options
	if options.FromContext(ctx).PreferencePolicy == options.PreferencePolicyIgnore {
		opts = append(opts, scheduling.IgnorePreferences)
	}
	opts = append(opts, scheduling.MinValuesPolicy(options.FromContext(ctx).MinValuesPolicy))
	opts = append(opts, schedulerOpts...)
	// Both consolidation candidate pods and pods on already-deleting nodes are migrating off their current nodes, so
	// the DRA allocator should treat the devices they hold as available for reallocation (and re-allocate their claims).
	deletingPodUIDs := sets.New(lo.Map(append(candidatePods, deletingNodePods...), func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	scheduler, err := provisioner.NewScheduler(
		log.IntoContext(ctx, operatorlogging.NopLogger),
		pods,
		remainingNodes,
		deletingPodUIDs,
		opts...,
	)
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("creating scheduler, %w", err)
	}

	results, err := scheduler.Solve(log.IntoContext(ctx, operatorlogging.NopLogger), pods)
	if err != nil {
		return scheduling.Results{}, fmt.Errorf("scheduling pods, %w", err)
	}
	results = results.TruncateInstanceTypes(ctx, scheduling.MaxInstanceTypes)
	deletingNodePodKeys := lo.SliceToMap(deletingNodePods, func(p *corev1.Pod) (client.ObjectKey, any) {
		return client.ObjectKeyFromObject(p), nil
	})
	for _, n := range results.ExistingNodes {
		// We consider existing nodes for scheduling. When these nodes are unmanaged, their taint logic should
		// tell us if we can schedule to them or not; however, if these nodes are managed, we will still schedule to them
		// even if they are still in the middle of their initialization loop. In the case of disruption, we don't want
		// to proceed disrupting if our scheduling decision relies on nodes that haven't entered a terminal state.
		if !n.Initialized() {
			for _, p := range n.Pods {
				// Only add a pod scheduling error if it isn't on an already deleting node.
				// If the pod is on a deleting node, we assume one of two things has already happened:
				// 1. The node was manually terminated, at which the provisioning controller has scheduled or is scheduling a node
				//    for the pod.
				// 2. The node was chosen for a previous disruption command, we assume that the uninitialized node will come up
				//    for this command, and we assume it will be successful. If it is not successful, the node will become
				//    not terminating, and we will no longer need to consider these pods.
				if _, ok := deletingNodePodKeys[client.ObjectKeyFromObject(p)]; !ok {
					results.PodErrors[p] = NewUninitializedNodeError(n)
				}
			}
		}
	}
	return results, nil
}

// SimulateSchedulingWithReservedFallback runs the candidate-gone scheduling simulation for a single voluntary-disruption
// candidate and reports whether the candidate must be terminated before a replacement can be provisioned
// (Terminate-First Disruption, RFC kubernetes-sigs/karpenter#3203). When terminateFirst is true the caller should issue
// a delete-only command and let reactive provisioning refill the freed reservation slot instead of staging a
// replacement; the returned Results are the credit-back (pass 2) simulation so it can nominate the existing nodes that
// absorb the freed pods. When terminateFirst is false the Results are the pass-1 (replace-first / Blocked) simulation.
//
// It simulates up to twice:
//
//  1. The normal fallback simulation. In fallback mode a full reservation (Available=true, ReservationCapacity=0) does
//     not satisfy a pod, so the scheduler falls through to a lower-weight NodePool (e.g. on-demand) or a different
//     reservation that still has capacity. If every reschedulable pod places, terminateFirst is false and the caller
//     replaces-first with these Results (as it always has).
//
//  2. Only if pass 1 leaves pods pending AND terminateFirstEnabled is set by the caller AND the candidate itself holds a
//     reservation: if the NodePool's non-reserved fallback is only transiently unavailable (e.g. ICE), wait for it.
//     Otherwise, re-simulate in strict mode with the candidate's reservation slot credited back (modeling the slot it
//     will free on termination). If every pod then places, terminateFirst is true — deleting the candidate is exactly
//     what unblocks the reschedule. Strict mode makes surplus pods that wouldn't fit the freed slot fail rather than
//     fall back, and a reservation that is unavailable for another reason stays unschedulable, so we don't terminate
//     uselessly.
//
// A false terminateFirst with pods still pending in the returned Results is the caller's Blocked signal, unchanged.
func SimulateSchedulingWithReservedFallback(
	ctx context.Context,
	kubeClient client.Client,
	provisioner *provisioning.Provisioner,
	clk clock.Clock,
	recorder events.Recorder,
	candidate *Candidate,
	terminateFirstEnabled bool,
	simulationOpts SimulationOptions,
) (results scheduling.Results, terminateFirst bool, err error) {
	// Pass 1: replace-first feasibility.
	results, err = SimulateScheduling(ctx, kubeClient, provisioner, clk, recorder, nil, simulationOpts, candidate)
	if err != nil || results.AllNonPendingPodsScheduled() {
		return results, false, err
	}

	// The gate is caller-supplied so each method controls terminate-first independently (drift: TerminateFirstDrift,
	// repair: TerminateFirstRepair). Only a reserved candidate is eligible: its slot is finite and exclusive, so a
	// replacement can't be staged until the old node frees it — on-demand/spot can just add a node (replace-first).
	reservationID := candidate.Labels()[cloudprovider.ReservationIDLabel]
	if !terminateFirstEnabled || candidate.capacityType != v1.CapacityTypeReserved || reservationID == "" {
		return results, false, nil
	}
	if awaitsTransientCapacity(ctx, provisioner.InstanceTypes(), candidate) {
		return results, false, nil
	}

	// Pass 2: terminate-first feasibility — credit the candidate's reservation slot back and require every pod to place
	// under strict mode.
	tfResults, err := SimulateScheduling(ctx, kubeClient, provisioner, clk, recorder,
		[]scheduling.Options{scheduling.DisableReservedCapacityFallback, scheduling.CreditReservationCapacity(reservationID, 1)}, simulationOpts, candidate)
	if err != nil {
		return results, false, err
	}
	if tfResults.AllNonPendingPodsScheduled() {
		// Return the credit-back Results, not pass 1's: this is the accurate post-termination picture (reactive
		// provisioning runs strict with the freed slot available), so the caller nominates the existing nodes that
		// absorb the freed pods without spuriously reporting the reserved-bound pods as unschedulable.
		return tfResults, true, nil
	}
	return results, false, nil
}

// instanceTypesAreSubset returns true if the lhs slice of instance types are a subset of the rhs.
func instanceTypesAreSubset(lhs []*cloudprovider.InstanceType, rhs []*cloudprovider.InstanceType) bool {
	rhsNames := sets.New[string](lo.Map(rhs, func(t *cloudprovider.InstanceType, i int) string { return t.Name })...)
	lhsNames := sets.New[string](lo.Map(lhs, func(t *cloudprovider.InstanceType, i int) string { return t.Name })...)
	return len(rhsNames.Intersection(lhsNames)) == len(lhsNames)
}

// GetCandidates returns nodes that appear to be currently deprovisionable based off of their nodePool.
// The candidates are the launched NodeClaims, with the pods bound to their Nodes, and their NodePools' instance types.
func GetCandidates(ctx context.Context, nodeClaims *karpentercluster.NodeClaims, podsByNode *pod.Index[string],
	instanceTypes *karpentercluster.InstanceTypes, kubeClient client.Client, recorder events.Recorder, clk clock.Clock,
	cloudProvider cloudprovider.CloudProvider, shouldDisrupt CandidateFilter, disruptionClass string, queue *Queue,
) ([]*Candidate, error) {
	candidates, _, err := GetCandidatesWithTotals(ctx, nodeClaims, podsByNode, instanceTypes, kubeClient, recorder, clk, cloudProvider, shouldDisrupt, disruptionClass, queue, nil)
	return candidates, err
}

// GetCandidatesWithTotals returns candidates and NodePoolTotals computed from all
// candidates before filtering, so balanced scoring normalizes against the full pool.
// When nodePools is non-nil, TotalCost is each NodePool's derived Cost rather
// than re-summed from candidates.
func GetCandidatesWithTotals(ctx context.Context, nodeClaims *karpentercluster.NodeClaims, podsByNode *pod.Index[string],
	instanceTypes *karpentercluster.InstanceTypes, kubeClient client.Client, recorder events.Recorder, clk clock.Clock,
	cloudProvider cloudprovider.CloudProvider, shouldDisrupt CandidateFilter, disruptionClass string, queue *Queue, nodePools *karpentercluster.NodePools,
) ([]*Candidate, map[string]NodePoolTotals, error) {
	nodePoolMap, nodePoolToInstanceTypesMap, err := BuildNodePoolMap(ctx, kubeClient, cloudProvider, instanceTypes)
	if err != nil {
		return nil, nil, err
	}
	pdbs, err := pdb.NewLimits(ctx, kubeClient)
	if err != nil {
		return nil, nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	// We use a clock which has a fixed value for now so all candidates get the same value.
	// now is used in the calculation of DisruptionCost.
	// Using a fixed value is important for repair which tie-breaks candidates based on their DisruptionCost.
	// We don't want the order in which candidates are evaluated to affect their DisruptionCost.
	var fixedNowClk clock.Clock = fixedNowClock{Clock: clk, now: clk.Now()}
	// The candidates only read their entries; one that's written is copied first.
	allNodes := launchedNodeClaims(nodeClaims)
	allCandidates := lo.FilterMap(allNodes, func(n karpentercluster.NodeClaimEntry, _ int) (*Candidate, bool) {
		cn, e := NewCandidate(ctx, podsByNode, recorder,
			fixedNowClk, n, pdbs, nodePoolMap, nodePoolToInstanceTypesMap, queue, disruptionClass)
		return cn, e == nil
	})
	// Compute totals using ALL nodes for disruption cost denominator (RFC requirement:
	// "Non-candidate nodes still contribute to the denominators").
	nodePoolTotals := computeNodePoolTotals(ctx, allCandidates, lo.Map(allNodes, func(n karpentercluster.NodeClaimEntry, _ int) karpentercluster.NodeView {
		return karpentercluster.ViewOfNodeClaim(n)
	}), nodePools)
	filtered := lo.Filter(allCandidates, func(c *Candidate, _ int) bool { return shouldDisrupt(ctx, c) })
	return filtered, nodePoolTotals, nil
}

// GetCandidatesOf returns the candidates GetCandidates would return among the launched NodeClaims named, each read
// from the store as it is now, such as a command's candidates as it's validated, without building a candidate of every
// other node.
func GetCandidatesOf(ctx context.Context, names []string, nodeClaims *karpentercluster.NodeClaims, podsByNode *pod.Index[string],
	instanceTypes *karpentercluster.InstanceTypes, kubeClient client.Client, recorder events.Recorder, clk clock.Clock,
	cloudProvider cloudprovider.CloudProvider, shouldDisrupt CandidateFilter, disruptionClass string, queue *Queue,
) ([]*Candidate, error) {
	nodePoolMap, nodePoolToInstanceTypesMap, err := BuildNodePoolMap(ctx, kubeClient, cloudProvider, instanceTypes)
	if err != nil {
		return nil, err
	}
	pdbs, err := pdb.NewLimits(ctx, kubeClient)
	if err != nil {
		return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	var fixedNowClk clock.Clock = fixedNowClock{Clock: clk, now: clk.Now()}
	var candidates []*Candidate
	for _, name := range names {
		// The candidates only read their entries; one that's written is copied first.
		e, ok := nodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		if !ok || !karpentercluster.Launched(e) {
			continue
		}
		cn, err := NewCandidate(ctx, podsByNode, recorder, fixedNowClk, e, pdbs, nodePoolMap, nodePoolToInstanceTypesMap, queue, disruptionClass)
		if err != nil || !shouldDisrupt(ctx, cn) {
			continue
		}
		candidates = append(candidates, cn)
	}
	return candidates, nil
}

// fixedNowClock is a clock that has a fixed value for now.
type fixedNowClock struct {
	clock.Clock
	now time.Time
}

func (c fixedNowClock) Now() time.Time                  { return c.now }
func (c fixedNowClock) Since(t time.Time) time.Duration { return c.now.Sub(t) }

// BuildNodePoolMap builds a provName -> nodePool map and a provName -> instanceName -> instance type map, each
// NodePool's instance types read from instanceTypes with its NodeOverlays applied.
func BuildNodePoolMap(ctx context.Context, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, instanceTypes *karpentercluster.InstanceTypes) (map[string]*v1.NodePool, map[string]map[string]*cloudprovider.InstanceType, error) {
	nodePoolMap := map[string]*v1.NodePool{}
	nodePools, err := nodepoolutils.ListManaged(ctx, kubeClient, cloudProvider)
	if err != nil {
		return nil, nil, fmt.Errorf("listing node pools, %w", err)
	}

	nodePoolToInstanceTypesMap := map[string]map[string]*cloudprovider.InstanceType{}
	for _, np := range nodePools {
		nodePoolMap[np.Name] = np

		nodePoolInstanceTypes, ok := instanceTypes.NodePool(np)
		if !ok {
			// don't error out on building the node pool, we just won't be able to handle any nodes that
			// were created by it until its instance types sync
			log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).V(1).Info("skipping, awaiting its instance types")
			continue
		}
		if len(nodePoolInstanceTypes) == 0 {
			continue
		}
		nodePoolToInstanceTypesMap[np.Name] = map[string]*cloudprovider.InstanceType{}
		for _, it := range nodePoolInstanceTypes {
			nodePoolToInstanceTypesMap[np.Name][it.Name] = it
		}
	}
	return nodePoolMap, nodePoolToInstanceTypesMap, nil
}

// NodePoolStats returns the NodePool's nodes counted toward its disruption budgets, and how many of them already
// consume the budget for reason. A node consumes a budget when it is:
//  1. Marked for deletion (a disruption is already in flight),
//  2. Rebooting, or re-initializing after a successful reboot (an in-place disruption is still in flight), for every
//     reason, so that other methods don't disrupt concurrently and exceed the budget, or
//  3. NotReady, except for the Unhealthy (repair) budget.
//
// Repair must not count merely-unhealthy nodes: NotReady is precisely repair's trigger, so counting those nodes against
// the repair budget would let a wave of unhealthy nodes starve the very budget that repairs them (a node.health cohort
// could zero the budget and freeze repair). An in-flight repair still counts once its candidate carries the deletion mark.
// Other reasons keep the reason-agnostic "unhealthy nodes consume budget" semantics introduced for consolidation/drift
// (kubernetes-sigs/karpenter#981). Cluster state derives the counts as nodes change; karpentercluster.NodePoolFields.Disruption
// says which nodes count.
func NodePoolStats(nodePools *karpentercluster.NodePools, nodePool string, reason v1.DisruptionReason) (numNodes, disrupting int) {
	e, _ := nodePools.Get(nodePool, client.UnsafeDisableDeepCopy)
	return budgetStats(e.Derived.Disruption, reason)
}

// budgetStats returns the nodes d counts toward a NodePool's disruption budgets, and how many of them consume the
// budget for reason, as NodePoolStats says.
func budgetStats(d karpentercluster.NodePoolDisruption, reason v1.DisruptionReason) (numNodes, disrupting int) {
	return d.Nodes, d.Disrupting + lo.Ternary(reason == v1.DisruptionReasonUnhealthy, 0, d.NotReady)
}

// budgetAllows returns the admit of a disruption held against a NodePool's budget for reason
// (karpentercluster.NodePools.ReserveDisruption): it accepts the NodePool's entry while the nodes it counts as consuming
// the budget, the held one among them, are within what the NodePool's budgets allow. It reads each budget's schedule at
// the time it's made, so that it never reads the clock under the store's lock.
func budgetAllows(clk clock.Clock, reason v1.DisruptionReason) func(karpentercluster.NodePoolEntry) bool {
	at := frozenClock{Clock: clk, now: clk.Now()}
	return func(e karpentercluster.NodePoolEntry) bool {
		if e.Object == nil {
			return false
		}
		numNodes, disrupting := budgetStats(e.Derived.Disruption, reason)
		return disrupting <= e.Object.MustGetAllowedDisruptions(at, numNodes, reason)
	}
}

// writeHeld runs write, which records the decision hold holds for, such as a reboot's status patch, and releases the
// hold if write definitely failed. Otherwise the record write made covers the hold once cluster state sees it, or the
// hold expires, for a write that may or may not have landed.
func writeHeld(hold *state.Hold, write func() error) error {
	err := write()
	if err != nil && !mayHaveWritten(err) {
		hold.Release()
	}
	return err
}

// mayHaveWritten returns whether a write that returned err may have succeeded.
func mayHaveWritten(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsUnexpectedServerError(err)
}

// frozenClock is a clock whose Now is fixed.
type frozenClock struct {
	clock.Clock
	now time.Time
}

func (c frozenClock) Now() time.Time { return c.now }

// NodePoolBudgetMap returns the disruptions each NodePool still allows for reason, clamped to zero.
func NodePoolBudgetMap(ctx context.Context, clk clock.Clock, nodePools *karpentercluster.NodePools, managed map[string]*v1.NodePool, reason v1.DisruptionReason) map[string]int {
	out := map[string]int{}
	for name, np := range managed {
		numNodes, disrupting := NodePoolStats(nodePools, name, reason)
		allowed := np.MustGetAllowedDisruptions(clk, numNodes, reason)
		remaining := allowed - disrupting
		if remaining < 0 {
			log.FromContext(ctx).V(1).WithValues(
				"nodePool", name,
				"reason", string(reason),
				"allowed", allowed,
				"disrupting", disrupting,
			).Info("disruption budget already exhausted; clamping to 0")
			remaining = 0
		}
		out[name] = remaining
	}
	return out
}

// BuildDisruptionBudgets prepares our disruption budget mapping. The disruption budget maps each disruption reason to the number of allowed disruptions.
// We calculate allowed disruptions by taking the max disruptions allowed by disruption reason and subtracting the number of nodes that are NotReady and already being deleted by that disruption reason.
func BuildDisruptionBudgetMapping(ctx context.Context, nodePools *karpentercluster.NodePools, clk clock.Clock, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, recorder events.Recorder, reason v1.DisruptionReason) (map[string]int, error) {
	disruptionBudgetMapping := map[string]int{}
	managed, err := nodepoolutils.ListManaged(ctx, kubeClient, cloudProvider)
	if err != nil {
		return disruptionBudgetMapping, fmt.Errorf("listing node pools, %w", err)
	}
	for _, nodePool := range managed {
		numNodes, disrupting := NodePoolStats(nodePools, nodePool.Name, reason)

		allowedDisruptions := nodePool.MustGetAllowedDisruptions(clk, numNodes, reason)
		disruptionBudgetMapping[nodePool.Name] = lo.Max([]int{allowedDisruptions - disrupting, 0})
		NodePoolAllowedDisruptions.Set(float64(allowedDisruptions), map[string]string{
			metrics.NodePoolLabel: nodePool.Name, metrics.ReasonLabel: strings.ToLower(string(reason)),
		})
		NodePoolNodesConsumingBudgets.Set(float64(disrupting), map[string]string{
			metrics.NodePoolLabel: nodePool.Name, metrics.ReasonLabel: strings.ToLower(string(reason)),
		})
		if numNodes != 0 && allowedDisruptions == 0 {
			recorder.Publish(disruptionevents.NodePoolBlockedForDisruptionReason(nodePool, reason))
		}
	}
	return disruptionBudgetMapping, nil
}

// mapCandidates maps the list of proposed candidates with the current state
func mapCandidates(proposed, current []*Candidate) []*Candidate {
	proposedNames := sets.New[string](lo.Map(proposed, func(c *Candidate, i int) string { return c.Name() })...)
	return lo.Filter(current, func(c *Candidate, _ int) bool {
		return proposedNames.Has(c.Name())
	})
}

// templateCompatible reports whether the NodePool template could launch into the offering. An offering outside its
// instance type's zones can never launch.
func templateCompatible(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType, o *cloudprovider.Offering) bool {
	return templateCompatibleInstanceType(nct, it) && templateCompatibleOffering(nct, it, o)
}

// templateCompatibleInstanceType is templateCompatible's instance-type half.
func templateCompatibleInstanceType(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType) bool {
	return nct.Requirements.IsCompatible(it.Requirements, pkgscheduling.AllowUndefinedWellKnownLabels)
}

// templateCompatibleOffering is templateCompatible's offering half.
func templateCompatibleOffering(nct *scheduling.NodeClaimTemplate, it *cloudprovider.InstanceType, o *cloudprovider.Offering) bool {
	return it.Requirements.Get(corev1.LabelTopologyZone).Has(o.Zone()) &&
		nct.Requirements.IsCompatible(o.Requirements, pkgscheduling.AllowUndefinedWellKnownLabels)
}

// staticReservations reports whether a static NodePool's replacement can only land in full capacity reservations, so
// pre-spinning it would fail to launch until a reserved node frees its slot, and which compatible reservations are still
// offered (Available, even if full). A compatible non-reserved offering, even a transiently unavailable one, means the
// replacement doesn't depend on a reservation slot, so the NodePool waits for that capacity rather than terminating
// first. A non-reserved offering that isn't Compatible can never launch, so it doesn't count. A static
// replacement is the bare NodePool template, so this is an offering lookup rather than a scheduling simulation.
func staticReservations(instanceTypes *karpentercluster.InstanceTypes, np *v1.NodePool, nct *scheduling.NodeClaimTemplate) (bool, sets.Set[string], error) {
	its, ok := instanceTypes.NodePool(np)
	if !ok {
		return false, nil, serrors.Wrap(fmt.Errorf("instance types aren't synced"), "NodePool", klog.KObj(np))
	}
	offered := sets.New[string]()
	for _, it := range its {
		// Check the instance type once: nearly every offering passes the field check below.
		if !templateCompatibleInstanceType(nct, it) {
			continue
		}
		for _, o := range it.Offerings {
			reserved := o.CapacityType() == v1.CapacityTypeReserved
			if (!reserved && !o.Compatible) || !templateCompatibleOffering(nct, it, o) {
				continue
			}
			if !reserved || o.Launchable() {
				return false, nil, nil
			}
			if o.Available {
				offered.Insert(o.ReservationID())
			}
		}
	}
	return true, offered, nil
}

// awaitsTransientCapacity reports whether the candidate's NodePool has a non-reserved offering that's only transiently
// unavailable (Compatible but not Available) and that every reschedulable pod could use.
func awaitsTransientCapacity(ctx context.Context, instanceTypes *karpentercluster.InstanceTypes, c *Candidate) bool {
	// The simulation drops instance types with no Available offering, so look them up.
	its, ok := instanceTypes.NodePool(c.NodePool)
	if !ok {
		// We can't rule out a fallback that may come back, so wait.
		log.FromContext(ctx).WithValues("NodePool", klog.KObj(c.NodePool)).Info("waiting instead of terminating first, its instance types aren't synced")
		return true
	}
	nct := scheduling.NewNodeClaimTemplate(c.NodePool)
	podReqs := lo.Map(c.reschedulablePods, func(p *corev1.Pod, _ int) pkgscheduling.Requirements {
		return pkgscheduling.NewStrictPodRequirements(p)
	})
	for _, it := range its {
		for _, o := range it.Offerings {
			if o.Available || !o.Compatible || o.CapacityType() == v1.CapacityTypeReserved || !templateCompatible(nct, it, o) {
				continue
			}
			if lo.EveryBy(podReqs, func(r pkgscheduling.Requirements) bool {
				return r.IsCompatible(it.Requirements, pkgscheduling.AllowUndefinedWellKnownLabels) && r.IsCompatible(o.Requirements, pkgscheduling.AllowUndefinedWellKnownLabels)
			}) {
				return true
			}
		}
	}
	return false
}

// holdsOfferedReservation reports whether the candidate holds a slot in a reservation that's still offered, so
// terminating it frees a slot its refill can launch into.
func holdsOfferedReservation(c *Candidate, offered sets.Set[string]) bool {
	return c.capacityType == v1.CapacityTypeReserved && offered.Has(c.Labels()[cloudprovider.ReservationIDLabel])
}
