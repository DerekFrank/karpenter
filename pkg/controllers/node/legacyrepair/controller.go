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

package legacyrepair

import (
	"context"
	"fmt"
	"regexp"
	"time"

	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

var allowedUnhealthyPercent = intstr.FromString("20%")

// Controller is the legacy node.health repair controller, which deletes unhealthy NodeClaims directly instead of
// repairing them through the disruption controller. It runs in place of the repair disruption method when
// --legacy-node-repair is set, and is planned for deprecation.
type Controller struct {
	clock         clock.Clock
	recorder      events.Recorder
	kubeClient    client.Client
	cloudProvider cloudprovider.CloudProvider
	nodes         *clusternode.Store
	// nodeClaims and nodeClaimsByProviderID find an unhealthy Node's NodeClaim by its providerID.
	nodeClaims             *clusternodeclaim.Store
	nodeClaimsByProviderID *clusternodeclaim.Index[string]
	policies               []replacePolicy
	// nodePools and clusters hold the counts of the Nodes, and of those a replace policy matches, per NodePool
	// (LegacyNodeHealth) and across the cluster (NodeHealth), which Register derives with the policies.
	nodePools *karpentercluster.NodePools
	clusters  *karpentercluster.Clusters
	// conditions is the Node store as a source narrowed to the policy conditions of each managed Node, built in
	// Register.
	conditions source.SyncingSource
}

// policyCondition is what of a managed Node's condition of a policy's type wakes the controller.
type policyCondition struct {
	Type               corev1.NodeConditionType
	Status             corev1.ConditionStatus
	LastTransitionTime metav1.Time
	// Reason is the condition's reason for a policy that matches on it, and empty for one that doesn't.
	Reason string
}

// replacePolicy is a ReplaceNode RepairPolicy. The legacy controller can only replace nodes, so it ignores policies with
// any other action.
type replacePolicy struct {
	cloudprovider.RepairPolicy
	reasonRegex *regexp.Regexp
}

// NewController constructs a controller instance
func NewController(kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, nodes *clusternode.Store,
	nodeClaims *clusternodeclaim.Store, nodeClaimsByProviderID *clusternodeclaim.Index[string],
	nodePools *karpentercluster.NodePools, clusters *karpentercluster.Clusters, clock clock.Clock, recorder events.Recorder) *Controller {
	var policies []replacePolicy
	for _, policy := range cloudProvider.RepairPolicies() {
		if policy.Action != cloudprovider.ReplaceNode {
			continue
		}
		policies = append(policies, replacePolicy{
			RepairPolicy: policy,
			reasonRegex:  lo.Ternary(policy.ReasonRegex == "", nil, regexp.MustCompile(policy.ReasonRegex)),
		})
	}
	return &Controller{
		clock:                  clock,
		recorder:               recorder,
		kubeClient:             kubeClient,
		cloudProvider:          cloudProvider,
		nodes:                  nodes,
		nodeClaims:             nodeClaims,
		nodeClaimsByProviderID: nodeClaimsByProviderID,
		nodePools:              nodePools,
		clusters:               clusters,
		policies:               policies,
	}
}

// unhealthy reports whether one of the policies matches the Node's condition of the policy's type.
func unhealthy(policies []replacePolicy, node *corev1.Node) bool {
	return lo.ContainsBy(policies, func(policy replacePolicy) bool {
		return policy.matches(nodeutils.GetCondition(node, policy.ConditionType))
	})
}

// matches reports whether the node's condition for the policy's type has the policy's status and, for a policy with a
// ReasonRegex, a matching reason.
func (p replacePolicy) matches(nodeCondition corev1.NodeCondition) bool {
	return nodeCondition.Status == p.ConditionStatus && (p.reasonRegex == nil || p.reasonRegex.MatchString(nodeCondition.Reason))
}

func (c *Controller) Name() string {
	return "node.health"
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	// The controller's own node health counts, by the replace policies, which aren't the repair policy matcher's: a
	// change of them wakes the unhealthy managed Nodes they may have held back.
	byPolicies := func(node *corev1.Node) bool { return unhealthy(c.policies, node) }
	managed := func(node *corev1.Node) bool { return nodeutils.IsManaged(node, c.cloudProvider) }
	nodePoolHealth := c.nodePools.DeriveLegacyNodeHealth(c.nodes, byPolicies).Source(managed)
	clusterHealth := c.clusters.DeriveNodeHealth(c.nodes, byPolicies).Source(managed)
	// conditions narrows each Node's entry to what the policies read of its conditions of their types while it's
	// managed: the status and transition time, and the reason for a policy with a ReasonRegex. So a Node becoming
	// managed, one of those conditions transitioning, or a reason a policy matches on changing wakes the controller, and
	// a heartbeat doesn't.
	c.conditions = c.nodes.Source(karpenterstate.SemanticTileOf(c.nodes.Reader, func(_ string, e clusternode.Entry) any {
		if !nodeutils.IsManaged(e.Object, c.cloudProvider) {
			return nil
		}
		return lo.Map(c.policies, func(p replacePolicy, _ int) policyCondition {
			cond := nodeutils.GetCondition(e.Object, p.ConditionType)
			return policyCondition{Type: p.ConditionType, Status: cond.Status, LastTransitionTime: cond.LastTransitionTime,
				Reason: lo.Ternary(p.reasonRegex != nil, cond.Reason, "")}
		})
	}))
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.conditions).
		WithOptions(controller.Options{
			RateLimiter:             reasonable.RateLimiter(),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000),
		}).
		// The node counts that guard repair are only whole once cluster state has synced.
		WatchesRawSource(karpenterstate.Requires(c.nodes, c.nodeClaims)).
		// A change of the counts that guard repair reconciles the unhealthy Nodes they may have held back.
		WatchesRawSource(nodePoolHealth).
		WatchesRawSource(clusterHealth).
		Complete(reconcile.AsReconciler(m.GetClient(), c))
}

func (c *Controller) Reconcile(ctx context.Context, node *corev1.Node) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	// Only this cloud provider's Nodes are repaired: another provider's Node can carry a providerID that a managed
	// NodeClaim also has. The sources enqueue only managed Nodes, but a Node can stop being managed before it's read.
	if !nodeutils.IsManaged(node, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	nodeClaim, err := nodeutils.NodeClaimForNodeFrom(c.nodeClaimsByProviderID, node)
	if err != nil {
		return reconcile.Result{}, nodeutils.IgnoreDuplicateNodeClaimError(nodeutils.IgnoreNodeClaimNotFoundError(err))
	}
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nodeClaim)))

	unhealthyNodeCondition, policyTerminationDuration := c.findUnhealthyConditions(node)
	if unhealthyNodeCondition == nil {
		return reconcile.Result{}, nil
	}

	// If the Node is unhealthy, but has not reached its full toleration disruption
	// requeue at the termination time of the unhealthy node
	terminationTime := unhealthyNodeCondition.LastTransitionTime.Add(policyTerminationDuration)
	if c.clock.Now().Before(terminationTime) {
		return reconcile.Result{RequeueAfter: terminationTime.Sub(c.clock.Now())}, nil //storelint:deadline the repair policy's toleration
	}

	// If a nodeclaim does have a nodepool label, validate the nodeclaims inside the nodepool are healthy (i.e bellow the allowed threshold)
	// In the case of standalone nodeclaim, validate the nodes inside the cluster are healthy before proceeding
	// to repair the nodes
	nodePoolName, found := nodeClaim.Labels[v1.NodePoolLabelKey]
	if found {
		if !c.isNodePoolHealthy(nodePoolName) {
			if err := c.publishNodePoolHealthEvent(ctx, node, nodeClaim, nodePoolName); err != nil {
				return reconcile.Result{}, err
			}
			return reconcile.Result{}, nil
		}
	} else {
		if !c.isClusterHealthy() {
			c.recorder.Publish(NodeRepairBlockedUnmanagedNodeClaim(node, nodeClaim, fmt.Sprintf("more then %s nodes are unhealthy in the cluster", allowedUnhealthyPercent.String()))...)
			return reconcile.Result{}, nil
		}
	}
	// For unhealthy past the tolerationDisruption window we can forcefully terminate the node
	if err := c.annotateTerminationGracePeriod(ctx, nodeClaim); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	return c.deleteNodeClaim(ctx, nodeClaim, node, unhealthyNodeCondition)
}

// deleteNodeClaim removes the NodeClaim from the api-server
func (c *Controller) deleteNodeClaim(ctx context.Context, nodeClaim *v1.NodeClaim, node *corev1.Node, unhealthyNodeCondition *corev1.NodeCondition) (reconcile.Result, error) {
	if !nodeClaim.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}
	if err := c.kubeClient.Delete(ctx, nodeClaim); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	// The deletion timestamp has successfully been set for the Node, update relevant metrics.
	log.FromContext(ctx).Info("deleting unhealthy node")
	labels := map[string]string{
		metrics.ReasonLabel:              metrics.UnhealthyReason,
		metrics.NodePoolLabel:            node.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:        node.Labels[v1.CapacityTypeLabelKey],
		metrics.ConsolidationPolicyLabel: "",
		metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(nodeClaim),
	}
	metrics.NodeClaimsDisruptedTotal.Inc(labels)
	// Pods on the node have not yet started draining at this point — list captures
	// the pre-disruption state. Errors don't fail the reconcile; the metric reports 0.
	reschedulablePods, err := nodeutils.ReschedulablePods(ctx, c.kubeClient, node.Name)
	if err != nil {
		log.FromContext(ctx).V(1).Info("listing reschedulable pods for disruption metric", "error", err.Error())
	}
	metrics.PodsDisruptionInitiatedTotal.Add(float64(len(reschedulablePods)), labels)
	disruption.NodeClaimsUnhealthyDisruptedTotal.Inc(map[string]string{
		disruption.RepairCondition.Name: pretty.ToSnakeCase(string(unhealthyNodeCondition.Type)),
		metrics.NodePoolLabel:           node.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:       node.Labels[v1.CapacityTypeLabelKey],
		disruption.ImageID.Name:         nodeClaim.Status.ImageID,
		metrics.TerminationModeLabel:    nodeclaimutils.DisruptionTerminationMode(nodeClaim),
	})
	return reconcile.Result{}, nil
}

// Find a node with a condition that matches one of the unhealthy conditions defined by the cloud provider
// If there are multiple unhealthy status condition we will requeue based on the condition closest to its terminationDuration
func (c *Controller) findUnhealthyConditions(node *corev1.Node) (nc *corev1.NodeCondition, cpTerminationDuration time.Duration) {
	requeueTime := time.Time{}
	for _, policy := range c.policies {
		// check the status, type, and reason on the condition
		nodeCondition := nodeutils.GetCondition(node, policy.ConditionType)
		if policy.matches(nodeCondition) {
			terminationTime := nodeCondition.LastTransitionTime.Add(policy.TolerationDuration)
			// Determine requeue time
			if requeueTime.IsZero() || requeueTime.After(terminationTime) {
				nc = new(nodeCondition)
				cpTerminationDuration = policy.TolerationDuration
				requeueTime = terminationTime
			}
		}
	}
	return nc, cpTerminationDuration
}

func (c *Controller) annotateTerminationGracePeriod(ctx context.Context, nodeClaim *v1.NodeClaim) error {
	if expirationTimeString, exists := nodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]; exists {
		expirationTime, err := time.Parse(time.RFC3339, expirationTimeString)
		if err == nil && expirationTime.Before(c.clock.Now()) {
			return nil
		}
	}
	stored := nodeClaim.DeepCopy()
	terminationTime := c.clock.Now().Format(time.RFC3339)
	nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{v1.NodeClaimTerminationTimestampAnnotationKey: terminationTime})

	if !equality.Semantic.DeepEqual(stored, nodeClaim) {
		if err := c.kubeClient.Patch(ctx, nodeClaim, client.MergeFrom(stored)); err != nil {
			return err
		}
		log.FromContext(ctx).WithValues(v1.NodeClaimTerminationTimestampAnnotationKey, terminationTime).Info("annotated nodeclaim")
	}
	return nil
}

// isNodePoolHealthy checks if the number of unhealthy nodes managed by the given NodePool exceeds the health threshold.
// defined by the cloud provider
// Up to 20% of Nodes may be unhealthy before the NodePool becomes unhealthy (or the nearest whole number, rounding up).
// For example, given a NodePool with three nodes, one may be unhealthy without rendering the NodePool unhealthy, even though that's 33% of the total nodes.
// This is analogous to how minAvailable and maxUnavailable work for PodDisruptionBudgets: https://kubernetes.io/docs/tasks/run-application/configure-pdb/#rounding-logic-when-specifying-percentages.
func (c *Controller) isNodePoolHealthy(nodePoolName string) bool {
	e, _ := c.nodePools.Get(nodePoolName, client.UnsafeDisableDeepCopy)
	return healthy(e.Derived.LegacyNodeHealth)
}

// isClusterHealthy checks the same threshold across every Node in the cluster, managed or not.
func (c *Controller) isClusterHealthy() bool {
	e, _ := c.clusters.Get(karpentercluster.TheCluster)
	return healthy(e.Derived.NodeHealth)
}

func healthy(counts karpentercluster.NodeCounts) bool {
	threshold := lo.Must(intstr.GetScaledValueFromIntOrPercent(new(allowedUnhealthyPercent), counts.Nodes, true))
	return counts.Unhealthy <= threshold
}

func (c *Controller) publishNodePoolHealthEvent(ctx context.Context, node *corev1.Node, nodeClaim *v1.NodeClaim, npName string) error {
	np := &v1.NodePool{}
	if err := c.kubeClient.Get(ctx, types.NamespacedName{Name: npName}, np); err != nil {
		return client.IgnoreNotFound(err)
	}
	c.recorder.Publish(NodeRepairBlocked(node, nodeClaim, np, fmt.Sprintf("more than %s nodes are unhealthy in the nodepool", allowedUnhealthyPercent.String()))...)
	return nil
}
