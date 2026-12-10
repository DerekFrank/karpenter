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
	"math"
	"sort"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

const (
	// repairUnhealthyThreshold stops repair for a NodePool when a correlated failure makes more than this fraction of
	// its nodes unhealthy. Disruption budgets continue to pace concurrent repairs below this safety threshold.
	repairUnhealthyThreshold = "20%"
)

// Repair is a voluntary disruption method that remediates unhealthy nodes. It replaces the standalone node.health
// controller: repair rides the shared disruption budget (reason "Unhealthy"), verifies rescheduling capacity before
// terminating workload-bearing nodes, orders candidates by rank + age/τ, and is vetoed by do-not-repair.
type Repair struct {
	consolidation
	policyMatcher *repair.PolicyMatcher
	rebootHistory *RebootHistory
}

// NewRepair constructs the repair method around policyMatcher, the matcher cluster state matches Nodes with. It panics
// when cluster state has none, since repair.NewPolicyMatcher only returns nil when node repair is disabled or replaced
// by --legacy-node-repair.
func NewRepair(c consolidation, policyMatcher *repair.PolicyMatcher) *Repair {
	if policyMatcher == nil {

		panic("node repair requires cluster state built with a repair policy matcher")
	}
	return &Repair{
		consolidation: c,
		policyMatcher: policyMatcher,
		rebootHistory: newRebootHistory(c.clock),
	}
}

// ShouldDisrupt is a predicate that filters candidates to nodes that have an unhealthy condition matching a
// RepairPolicy, have waited past that policy's toleration, and are not vetoed by the do-not-repair annotation. A vetoed
// node that repair would otherwise act on (a RepairPolicy is eligible) is reported with a Blocked event.
func (r *Repair) ShouldDisrupt(ctx context.Context, c *Candidate) bool {
	// Repair is behind the NodeRepair feature gate, and --legacy-node-repair replaces it with the node.health controller.
	if !options.FromContext(ctx).FeatureGates.NodeRepair || options.FromContext(ctx).LegacyNodeRepair {
		return false
	}
	// A disruption candidate always has a registered Node; a nil here is an invariant violation, so fail loud.
	if c.Node == nil {
		panic(fmt.Sprintf("repair candidate has no Node: %#v", c))
	}
	// Cluster state matches the Node against the repair policies as it changes; only the toleration is resolved here.
	c.RepairPolicyResult = repairResult(r.nodes, c.Entry, r.clock.Now())
	// Resolve rejects an empty Action, so this also skips healthy Nodes and those still within toleration.
	if !r.rebootHistory.Resolve(c) {
		return false
	}
	// do-not-repair is the operator's escape hatch: it blocks all repair on this node, whatever the drain bound. It's
	// checked once a policy is eligible (its toleration has elapsed), so the veto is reported only from then on, and
	// ahead of the drain-bound check, which it overrides.
	// TODO: revisit whether do-not-disrupt should also imply do-not-repair (kubernetes-sigs/karpenter#2424).
	if c.Annotations()[v1.DoNotRepairAnnotationKey] == "true" {
		r.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim,
			fmt.Sprintf("repair is blocked through the %q annotation", v1.DoNotRepairAnnotationKey))...)
		return false
	}
	if c.hasPodBlockers && c.RepairPolicyResult.TerminationGracePeriod == nil && c.NodeClaim.Spec.TerminationGracePeriod == nil {
		r.recorder.Publish(disruptionevents.Blocked(c.Node, c.NodeClaim,
			"repair requires a termination grace period to bypass blocking pods")...)
		return false
	}
	return true
}

// ComputeCommands orders eligible candidates by the repair score and returns one command for the highest-scoring
// candidate whose NodePool has budget. Workload-bearing candidates verify rescheduling capacity and pre-spin any
// required replacement; empty candidates may produce a delete-only command. Only one command per pass, mirroring drift.
//
// It logs the resolved repair decision for each candidate it acts on, which records why that policy and drain bound won.
func (r *Repair) ComputeCommands(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]Command, error) {
	cmds, err := r.computeCommands(ctx, disruptionBudgetMapping, candidates...)
	for _, cmd := range cmds {
		for _, c := range cmd.Candidates {
			log.FromContext(ctx).WithValues(append([]any{"Node", klog.KObj(c.Node)}, c.RepairPolicyResult.LogValues()...)...).Info("selected repair policy")
		}
	}
	return cmds, err
}

func (r *Repair) computeCommands(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]Command, error) {
	// We use a fixed value for now so all candidates get the same value
	// This is important for repair since it scores candidates based on their current age (calculated as now - eligibleAt).
	// We don't want the order in which candidates are evaluated to affect their age.
	now := r.clock.Now()
	sort.SliceStable(candidates, func(i, j int) bool {
		si, sj := candidates[i].RepairPolicyResult.ScoreAt(now), candidates[j].RepairPolicyResult.ScoreAt(now)
		if si != sj {
			return si > sj // higher score repairs first
		}
		// Deterministic tie-break: lower disruption cost, then node name, so the same set always yields the same order.
		if candidates[i].DisruptionCost != candidates[j].DisruptionCost {
			return candidates[i].DisruptionCost < candidates[j].DisruptionCost
		}
		return candidates[i].Name() < candidates[j].Name()
	})
	for _, candidate := range candidates {
		if r.breakerTripped(candidate.NodePool.Name) {
			r.recorder.Publish(disruptionevents.NodeRepairBlocked(candidate.Node, candidate.NodeClaim, candidate.NodePool,
				fmt.Sprintf("more than %s of nodes in nodepool %q are unhealthy", repairUnhealthyThreshold, candidate.NodePool.Name))...)
			continue
		}
		// Budgets only count initialized nodes, since an uninitialized node runs no workload to protect, so repairing one
		// neither needs nor consumes budget.
		if candidate.Initialized() && disruptionBudgetMapping[candidate.NodePool.Name] == 0 {
			continue
		}
		// Repair admits nodes with blocking (PDB / do-not-disrupt) pods only on the promise of this drain bound, so it
		// must be stamped before either replacement path returns a command.
		candidate.TerminationGracePeriod = effectiveDrainBound(candidate, candidate.RepairPolicyResult)
		// Reboot is in-place, so skip replacement and termination paths.
		if candidate.RepairPolicyResult.Action == cloudprovider.RebootNode {
			committed, err := r.commitReboot(ctx, candidate)
			if err != nil {
				return []Command{}, err
			}
			if !committed {
				continue
			}
			return []Command{{
				Candidates:          []*Candidate{candidate},
				PoolDisruptionCosts: computePoolDisruptionCosts([]*Candidate{candidate}),
				Reboot:              true,
			}}, nil
		}
		terminateFirstEnabled := options.FromContext(ctx).FeatureGates.TerminateFirstRepair

		// Static NodePools aren't reactively scheduled, so repair can't simulate a replacement — it mirrors StaticDrift.
		if candidate.OwnedByStaticNodePool() {
			np := candidate.NodePool
			e, _ := r.nodePools.Get(np.Name, client.UnsafeDisableDeepCopy)
			active := e.Derived.CreatedNodeClaims.Active

			// Skip until scale-down completes: a replacement would just be surplus the deprovisioner deletes.
			if int64(active) > lo.FromPtr(np.Spec.Replicas) {
				continue
			}

			nct := pscheduling.NewNodeClaimTemplate(np)
			// Only a candidate holding a slot in a still-offered reservation frees a slot the refill can use, so only it can
			// terminate first on full reservations; any other candidate can't be replaced either way, so it's blocked.
			// Checked only with terminate-first enabled, since without it there's nothing to do but replace first.
			var reservationsFull bool
			if terminateFirstEnabled {
				full, offered, err := staticReservations(r.provisioner.InstanceTypes(), np, nct)
				// Other candidates don't depend on this one, so one NodePool's failure doesn't stop repair for the rest.
				if err != nil {
					log.FromContext(ctx).Error(err, "skipping repair candidate, failed checking capacity reservations")
					continue
				}
				if full && !holdsOfferedReservation(candidate, offered) {
					r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, "static NodePool's capacity reservations are full and cannot stage a replacement")...)
					continue
				}
				reservationsFull = full
			}
			limit, ok := np.Spec.Limits[resources.Node]
			nodeLimit := lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
			// Atomic accounting, not a naive count: deleting/already-reserved nodes would otherwise let repair burst
			// past limits.nodes when commands race. A zero result reserves nothing, so the delete-only path leaks no
			// reservation; a non-zero result's slot is consumed by the replacement staged below. Full reservations are
			// checked first so the delete-only path never takes a slot. The reservation checks replicas again,
			// atomically, against the nodes other reservers hold too.
			var reservations nodepool.Reservations
			if !reservationsFull {
				var overReplicas bool
				reservations, overReplicas = r.queue.replicas.ReserveReplacements(np.Name, lo.FromPtr(np.Spec.Replicas), nodeLimit, 1)
				if overReplicas {
					// A refusal grants nothing here, since repair wants one; release whatever was granted all the same.
					reservations.Release()
					continue
				}
			}
			if len(reservations) == 0 {
				// Static provisioning refuses NotReady or deleting NodePools, so terminating first there would strand
				// the workload with no replacement.
				refillable := np.StatusConditions(status.WithObservedOnly()).Root().IsTrue() && np.DeletionTimestamp.IsZero()
				if !terminateFirstEnabled || !refillable {
					r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, lo.Ternary(reservationsFull,
						"static NodePool's capacity reservations are full and cannot stage a replacement",
						"static NodePool is at its node limit and cannot stage a replacement"))...)
					continue
				}
				return []Command{{
					Candidates:           []*Candidate{candidate},
					PoolDisruptionCosts:  computePoolDisruptionCosts([]*Candidate{candidate}),
					TerminateFirstReason: lo.Ternary(reservationsFull, TerminateFirstNoReservedCapacity, TerminateFirstStaticAtLimit),
				}}, nil
			}
			nct.Name = reservations[0].NodeClaimName
			result := pscheduling.Results{NewNodeClaims: []*pscheduling.NodeClaim{{NodeClaimTemplate: *nct, Reservation: reservations[0].Hold}}}
			return []Command{{
				Candidates:          []*Candidate{candidate},
				Replacements:        replacementsFromNodeClaims(result.NewNodeClaims...),
				Results:             result,
				PoolDisruptionCosts: computePoolDisruptionCosts([]*Candidate{candidate}),
			}}, nil
		}
		// Repair pre-spins for all reschedulable workload, including pods whose eviction is currently blocked.
		results, terminateFirst, err := SimulateSchedulingWithReservedFallback(ctx, r.kubeClient, r.provisioner, r.clock, r.recorder, candidate,
			terminateFirstEnabled, SimulationOptions{IncludeBlockedCandidatePods: true})
		if err != nil {
			if errors.Is(err, errCandidateDeleting) {
				continue
			}
			return []Command{}, err
		}
		if terminateFirst {
			// Carry the Results (no Replacements) so nodes that can absorb the freed pods get nominated.
			return []Command{{
				Candidates:           []*Candidate{candidate},
				Results:              results,
				PoolDisruptionCosts:  computePoolDisruptionCosts([]*Candidate{candidate}),
				TerminateFirstReason: TerminateFirstNoReservedCapacity,
			}}, nil
		}
		if !results.AllNonPendingPodsScheduled() {
			r.recorder.Publish(disruptionevents.Blocked(candidate.Node, candidate.NodeClaim, pretty.Sentence(results.NonPendingPodSchedulingErrors()))...)
			continue
		}
		return []Command{{
			Candidates:          []*Candidate{candidate},
			Replacements:        replacementsFromNodeClaims(results.NewNodeClaims...),
			Results:             results,
			PoolDisruptionCosts: computePoolDisruptionCosts([]*Candidate{candidate}),
		}}, nil
	}
	return []Command{}, nil
}

// commitReboot hands the candidate to the reboot controller and returns false if it is already rebooting or deleting,
// or if its NodePool's budget no longer allows it. It holds the reboot against the budget before it writes anything, so
// two decisions can't both spend the budget's last disruption, and releases the hold if no patch may have written the
// Rebooting condition.
func (r *Repair) commitReboot(ctx context.Context, candidate *Candidate) (bool, error) {
	// Re-read the NodeClaim as the store holds it now, since the candidate's entry is from when the pass began: another
	// decision may have started its reboot or deletion since. The read is a copy, which the patches write into. It
	// guards nothing on its own: the budget hold below admits one reboot at a time, and the optimistic locks reject a
	// patch of a NodeClaim that changed after this read.
	e, ok := r.nodeClaims.Get(candidate.NodeClaim.Name)
	if !ok {
		return false, nil
	}
	nodeClaim := e.Object
	if nodeClaim.StatusConditions().Get(v1.ConditionTypeRebooting).IsTrue() || !nodeClaim.DeletionTimestamp.IsZero() {
		return false, nil
	}
	// A node that counts toward no budget, such as one that hasn't initialized, holds nothing and is always admitted.
	hold := r.queue.deletion.ReserveDisruption(nodeClaim.Name, nodepool.ReservationTTL, budgetAllows(r.clock, r.Reason()))
	if hold == nil {
		return false, nil
	}
	// Fall back to the NodeClaim TGP; no TGP means an unbounded drain.
	tgp := candidate.TerminationGracePeriod
	if tgp == nil && nodeClaim.Spec.TerminationGracePeriod != nil {
		tgp = &nodeClaim.Spec.TerminationGracePeriod.Duration
	}
	stored := nodeClaim.DeepCopy()
	if tgp != nil {
		nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{
			v1.RebootTerminationGracePeriodAnnotationKey: tgp.String(),
		})
	} else {
		// A previous reboot may have left a bound behind.
		delete(nodeClaim.Annotations, v1.RebootTerminationGracePeriodAnnotationKey)
	}
	if !equality.Semantic.DeepEqual(stored.Annotations, nodeClaim.Annotations) {
		if err := r.kubeClient.Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			// The reboot isn't written however the annotation patch failed.
			hold.Release()
			return false, err
		}
	}
	stored = nodeClaim.DeepCopy()
	// Attribute reboot drain evictions to repair.
	nodeClaim.StatusConditions(status.WithClock(r.clock)).SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(r.Reason()), string(r.Reason()))
	nodeClaim.StatusConditions(status.WithClock(r.clock)).SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonRequested,
		fmt.Sprintf("rebooting for %s/%s", candidate.RepairPolicyResult.Condition, candidate.RepairPolicyResult.Reason))
	if err := writeHeld(hold, func() error {
		return r.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{}))
	}); err != nil {
		return false, err
	}
	r.rebootHistory.RecordCommittedReboot(nodeClaim.UID)
	log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nodeClaim)).Info("committed node reboot")
	return true, nil
}

// breakerTripped returns whether the NodePool's unhealthy-node fraction exceeds repairUnhealthyThreshold. It counts the
// Nodes labeled with the NodePool that cluster state holds, with or without a NodeClaim, and a Node counts as unhealthy
// as soon as one of its current conditions matches the provider policy set, regardless of policy toleration. The
// threshold rounds up so one unhealthy node does not halt repair in small pools.
func (r *Repair) breakerTripped(nodePool string) bool {
	e, _ := r.nodePools.Get(nodePool, client.UnsafeDisableDeepCopy)
	counts := e.Derived.NodeHealth
	thresholdValue := intstr.FromString(repairUnhealthyThreshold)
	return counts.Unhealthy > lo.Must(intstr.GetScaledValueFromIntOrPercent(&thresholdValue, counts.Nodes, true))
}

// effectiveDrainBound returns the drain bound for the candidate, carried on the Command and applied by the queue
// immediately before requesting deletion: min(matched policy TGP, NodeClaim TGP), or 0 for a forceful policy. nil
// means the policy sets no bound, so the NodeClaim's own TerminationGracePeriod is inherited (the default disruption
// behavior).
// TODO: the termination-timestamp deadline is a stopgap — replace once the termination flow has a formal contract
// (kubernetes-sigs/karpenter#3029, Formalize Node Termination Contract).
func effectiveDrainBound(c *Candidate, result repair.Result) *time.Duration {
	if result.TerminationGracePeriod == nil {
		return nil // inherit the NodeClaim's own TerminationGracePeriod
	}
	effective := *result.TerminationGracePeriod
	if ncTGP := c.NodeClaim.Spec.TerminationGracePeriod; ncTGP != nil && ncTGP.Duration < effective {
		effective = ncTGP.Duration
	}
	return &effective
}

func (r *Repair) Reason() v1.DisruptionReason { return v1.DisruptionReasonUnhealthy }

func (r *Repair) Class() string { return RepairDisruptionClass }

func (r *Repair) ConsolidationType() string { return "" }

// repairResult returns the repair decision for the managed node's Node at now, from the policy matches cluster state
// keeps current on the entry of the Node its NodeClaim's entry links. A node in flight has none. An empty Action means
// no policy applies or none has waited out its toleration yet. Tolerations are measured from no earlier than the end
// of the last reboot, since a node rejoins uninitialized after a successful reboot and its conditions may not have
// caught up yet.
func repairResult(nodes *clusternode.Store, e nodeclaim.Entry, now time.Time) repair.Result {
	if nodeclaim.InFlight(e) {
		return repair.Result{}
	}
	node, ok := nodes.Get(nodeclaim.ViewOfNodeClaim(e).NodeName(), client.UnsafeDisableDeepCopy)
	if !ok {
		return repair.Result{}
	}
	var rebootFinishedAt time.Time
	for i := range e.Object.Status.Conditions {
		if c := e.Object.Status.Conditions[i]; c.Type == v1.ConditionTypeRebooting && c.Status == metav1.ConditionFalse {
			rebootFinishedAt = c.LastTransitionTime.Time
		}
	}
	return repair.Resolve(node.Derived.RepairPolicyMatches, now, rebootFinishedAt)
}
