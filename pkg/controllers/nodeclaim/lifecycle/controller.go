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

package lifecycle

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"fmt"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/cluster/resourceslice"

	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/controllers/internal/mapped"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"github.com/patrickmn/go-cache"
	"go.uber.org/multierr"
	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	terminatorevents "sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator/events"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/utils/result"
)

const (
	minReconciles = 1000
	maxReconciles = 5000
)

// Controller is a NodeClaim Lifecycle controller that manages the lifecycle of the NodeClaim up until its termination
// The controller is responsible for ensuring that new Nodes get launched, that they have properly registered with
// the cluster as nodes and that they are properly initialized, ensuring that nodeclaims that do not have matching nodes
// after some liveness TTL are removed
type Controller struct {
	clock         clock.Clock
	kubeClient    client.Client
	cloudProvider cloudprovider.CloudProvider
	recorder      events.Recorder

	launch         *Launch
	registration   *Registration
	initialization *Initialization
	liveness       *Liveness

	// nodeClaims are the NodeClaims it reconciles, which a Node's and a ResourceSlice's events map to through the Node's
	// providerID, nodes their Nodes, and nodePools the NodePools whose registration outcomes Register claims.
	nodeClaims clusternodeclaim.Reader
	nodes      clusternode.Reader
	nodePools  *nodepool.Store
	// resourceSlices are the ResourceSlices, whose changes wake the NodeClaims of the Nodes they're local to.
	resourceSlices resourceslice.Reader
}

// NewController returns the NodeClaim lifecycle controller, which reads the NodeClaims from nodeClaims, their Nodes
// from nodes, the pods simulated on a NodeClaim from pods, a NodeClaim's NodePool from nodePools and its NodeClass from
// nodeClasses, and holds the NodePools' registration outcomes on nodePools.
func NewController(clk clock.Clock, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, recorder events.Recorder, pods pod.Reader,
	nodeClaims clusternodeclaim.Reader, nodes clusternode.Reader, nodePools *nodepool.Store, nodeClasses *nodeclass.Stores,
	registrationHooks []cloudprovider.NodeLifecycleHook, resourceSlices resourceslice.Reader) *Controller {
	outcomes := &launchOutcomes{nodePools: nodePools.Reader, nodeClasses: nodeClasses}
	return &Controller{
		nodeClaims:     nodeClaims,
		nodes:          nodes,
		nodePools:      nodePools,
		resourceSlices: resourceSlices,
		clock:          clk,
		kubeClient:     kubeClient,
		cloudProvider:  cloudProvider,
		recorder:       recorder,

		launch: &Launch{kubeClient: kubeClient, cloudProvider: cloudProvider, simulated: pods, cache: cache.New(time.Hour, time.Minute), recorder: recorder, clock: clk},
		registration: &Registration{kubeClient: kubeClient, cloudProvider: cloudProvider, recorder: recorder, registrationHooks: registrationHooks, clock: clk,
			nodes: nodes, outcomes: outcomes},
		initialization: &Initialization{kubeClient: kubeClient, clock: clk, nodes: nodes, resourceSlices: resourceSlices},
		liveness:       &Liveness{clock: clk, kubeClient: kubeClient, cloudProvider: cloudProvider, outcomes: outcomes},
	}
}

// nodeClaimAndNode is what wakes a NodeClaim of its own entry: its object, and the Node its owner reference links once
// registration syncs it, so that the Node's deletion wakes a NodeClaim that finalize holds until its Nodes are gone.
//
// +state:equal
type nodeClaimAndNode struct {
	NodeClaim *v1.NodeClaim
	Node      *corev1.Node
}

// nodeClaimChanges wakes a NodeClaim on each change of its object or of its linked Node.
func (c *Controller) nodeClaimChanges() source.SyncingSource {
	return c.nodeClaims.Source(state.SubsetOf(c.nodeClaims, func(_ string, e clusternodeclaim.Entry) nodeClaimAndNode {
		return nodeClaimAndNode{NodeClaim: e.Object, Node: clusternodeclaim.ViewOfNodeClaim(e).Node()}
	}))
}

// nodeChanges wakes the NodeClaims with a Node's providerID on each change of the Node, before registration links them
// and after: the NodeClaim store's providerID index maps the Node's request to them when the Node store enqueues it,
// so a NodeClaim's reconcile reads the Node it woke on. A Node that's gone maps to none: a linked one wakes its
// NodeClaim through nodeClaimChanges, and an unlinked one is no NodeClaim's to register.
func (c *Controller) nodeChanges() source.SyncingSource {
	return mapped.Source(c.nodes.Source(state.ObjectSubset(c.nodes)), func(r reconcile.Request) []reconcile.Request {
		e, ok := c.nodes.Get(r.Name, client.UnsafeDisableDeepCopy)
		if !ok || e.Object == nil {
			return nil
		}
		var reqs []reconcile.Request
		for _, nodeClaim := range nodeclaimutils.WithProviderID(c.nodeClaims, e.Object.Spec.ProviderID, client.UnsafeDisableDeepCopy) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(nodeClaim)})
		}
		return reqs
	})
}

// resourceSliceChanges wakes the NodeClaims of the Nodes a ResourceSlice is local to (resourceslice.Nodes) on each
// change of the slice, through the Node store's providerID and the NodeClaim store's index of it, as the slice store
// enqueues it. A slice that's gone wakes none, since its Nodes go with its entry: a pool losing a slice never completes
// a NodeClaim's initialization.
func (c *Controller) resourceSliceChanges() source.SyncingSource {
	return mapped.Source(c.resourceSlices.Source(state.ObjectSubset(c.resourceSlices)), func(r reconcile.Request) []reconcile.Request {
		e, ok := c.resourceSlices.Get(r.Name, client.UnsafeDisableDeepCopy)
		if !ok || e.Object == nil {
			return nil
		}
		var reqs []reconcile.Request
		for _, name := range resourceslice.Nodes(e.Object) {
			n, ok := c.nodes.Get(name, client.UnsafeDisableDeepCopy)
			if !ok || n.Object == nil {
				continue
			}
			for _, nodeClaim := range nodeclaimutils.WithProviderID(c.nodeClaims, n.Object.Spec.ProviderID, client.UnsafeDisableDeepCopy) {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(nodeClaim)})
			}
		}
		return reqs
	})
}

// Register claims the NodePools' registration outcomes, which registration and liveness hold, and starts the controller.
func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	registrations := nodepool.NewRegistrations(c.nodePools.Reader, nodepool.Fields.Registration.Holds(c.nodePools))
	c.registration.outcomes.registrations = registrations
	// higher concurrency limit since we want fast reaction to node syncing and launch
	maxConcurrentReconciles := utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), minReconciles, maxReconciles)
	qps, bucketSize := utilscontroller.GetTypedBucketConfigs(10, minReconciles, maxConcurrentReconciles)
	b := controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodeClaimChanges()).
		WatchesRawSource(c.nodeChanges())
	// When DRA is enabled, a NodeClaim is re-evaluated for initialization as its DRA drivers publish their pools. The
	// ResourceSlice store follows its kind only without --ignore-dra-requests.
	if !options.FromContext(ctx).IgnoreDRARequests {
		b = b.WatchesRawSource(c.resourceSliceChanges())
	}
	return b.
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedMaxOfRateLimiter[reconcile.Request](
				// back off until last attempt occurs ~90 seconds before nodeclaim expiration
				workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Second, time.Minute),
				// qps scales linearly at 1% of concurrentReconciles, bucket size is 10 * qps
				&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(qps), bucketSize)},
			),
			MaxConcurrentReconciles: maxConcurrentReconciles,
		}).
		Complete(c)
}

func (c *Controller) Name() string {
	return "nodeclaim.lifecycle"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodeClaim is a copy of the store's, which the controller patches.
	e, ok := c.nodeClaims.Get(req.Name)
	if !ok || e.Object == nil {
		return reconcile.Result{}, nil
	}
	nodeClaim := e.Object
	if nodeClaim.Status.ProviderID != "" {
		ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("provider-id", nodeClaim.Status.ProviderID))
	}
	if nodeClaim.Status.NodeName != "" {
		ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("Node", klog.KRef("", nodeClaim.Status.NodeName)))
	}
	if !nodeclaimutils.IsManaged(nodeClaim, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	if !nodeClaim.DeletionTimestamp.IsZero() {
		return c.finalize(ctx, nodeClaim)
	}

	// Add the finalizer immediately since we shouldn't launch if we don't yet have the finalizer.
	// Otherwise, we could leak resources
	stored := nodeClaim.DeepCopy()
	controllerutil.AddFinalizer(nodeClaim, v1.TerminationFinalizer)
	if !equality.Semantic.DeepEqual(nodeClaim, stored) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the finalizer list
		if err := c.kubeClient.Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			if errors.IsConflict(err) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}

	stored = nodeClaim.DeepCopy()
	var results []reconcile.Result
	var errs error
	for _, reconciler := range []reconcile.TypedReconciler[*v1.NodeClaim]{
		c.launch,
		c.registration,
		c.initialization,
		c.liveness,
	} {
		res, err := reconciler.Reconcile(ctx, nodeClaim)
		errs = multierr.Append(errs, err)
		results = append(results, res)
	}
	if !equality.Semantic.DeepEqual(stored, nodeClaim) {
		statusCopy := nodeClaim.DeepCopy()
		if err := c.kubeClient.Patch(ctx, nodeClaim, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(multierr.Append(errs, err))
		}

		if err := c.kubeClient.Status().Patch(ctx, statusCopy, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(multierr.Append(errs, err))
		}
		// We sleep here after a patch operation since we want to ensure that we are able to read our own writes
		// so that we avoid duplicating metrics and log lines due to quick re-queues from our node watcher
		// USE CAUTION when determining whether to increase this timeout or remove this line
		c.clock.Sleep(time.Second)
	}
	if errs != nil {
		return reconcile.Result{}, errs
	}
	return result.Min(results...), nil
}

func (c *Controller) finalize(ctx context.Context, nodeClaim *v1.NodeClaim) (reconcile.Result, error) {
	if !controllerutil.ContainsFinalizer(nodeClaim, v1.TerminationFinalizer) {
		return reconcile.Result{}, nil
	}
	if err := c.ensureTerminationGracePeriodTerminationTimeAnnotation(ctx, nodeClaim); err != nil {
		if errors.IsConflict(err) {
			return reconcile.Result{Requeue: true}, nil
		}
		return reconcile.Result{}, fmt.Errorf("adding nodeclaim terminationGracePeriod annotation, %w", err)
	}

	// Only delete Nodes if the NodeClaim has been registered. Deleting Nodes without the termination finalizer
	// may result in leaked leases due to a kubelet bug until k8s 1.29. The Node should be garbage collected after the
	// instance is terminated by CCM.
	// Upstream Kubelet Fix: https://github.com/kubernetes/kubernetes/pull/119661
	if nodeClaim.StatusConditions().Get(v1.ConditionTypeRegistered).IsTrue() {
		nodes := nodeclaimutils.AllNodesForNodeClaimFrom(c.nodes, nodeClaim)
		for _, node := range nodes {
			// If we still get the Node, but it's already marked as terminating, we don't need to call Delete again
			if !node.DeletionTimestamp.IsZero() {
				continue
			}
			// We delete nodes to trigger the node finalization and deletion flow
			if err := c.kubeClient.Delete(ctx, node); client.IgnoreNotFound(err) != nil {
				return reconcile.Result{}, err
			}
		}
		// We wait until all the nodes associated with this nodeClaim have completed their deletion before triggering the finalization of the nodeClaim
		if len(nodes) > 0 {
			return reconcile.Result{}, nil
		}
	}
	// We can expect ProviderID to be empty when there is a failure while launching the nodeClaim
	if nodeClaim.Status.ProviderID != "" {
		deleteErr := c.cloudProvider.Delete(ctx, nodeClaim)
		if cloudprovider.IgnoreNodeClaimNotFoundError(deleteErr) != nil {
			return reconcile.Result{}, deleteErr
		}
		stored := nodeClaim.DeepCopy()
		nodeClaim.StatusConditions(status.WithClock(c.clock)).SetTrue(v1.ConditionTypeInstanceTerminating)
		if !equality.Semantic.DeepEqual(stored, nodeClaim) {
			// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
			// can cause races due to the fact that it fully replaces the list on a change
			// Here, we are updating the status condition list
			if err := c.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
				if errors.IsNotFound(err) {
					return reconcile.Result{}, nil
				}
				if errors.IsConflict(err) {
					return reconcile.Result{Requeue: true}, nil
				}
				return reconcile.Result{}, err
			}
		}
		if !cloudprovider.IsNodeClaimNotFoundError(deleteErr) {
			return reconcile.Result{RequeueAfter: 5 * time.Second}, nil //statelint:deadline retry backoff for a failed instance delete
		}
		InstanceTerminationDurationSeconds.Observe(time.Since(nodeClaim.StatusConditions().Get(v1.ConditionTypeInstanceTerminating).LastTransitionTime.Time).Seconds(), map[string]string{
			metrics.NodePoolLabel: nodeClaim.Labels[v1.NodePoolLabelKey],
		})
	}
	stored := nodeClaim.DeepCopy() // The NodeClaim may have been modified in the EnsureTerminated function
	controllerutil.RemoveFinalizer(nodeClaim, v1.TerminationFinalizer)
	if !equality.Semantic.DeepEqual(stored, nodeClaim) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the finalizer list
		// https://github.com/kubernetes/kubernetes/issues/111643#issuecomment-2016489732
		if err := c.kubeClient.Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			if errors.IsConflict(err) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("removing termination finalizer, %w", err))
		}
		log.FromContext(ctx).Info("deleted nodeclaim")
		NodeClaimTerminationDurationSeconds.Observe(time.Since(stored.DeletionTimestamp.Time).Seconds(), map[string]string{
			metrics.NodePoolLabel: nodeClaim.Labels[v1.NodePoolLabelKey],
		})
		metrics.NodeClaimsTerminatedTotal.Inc(map[string]string{
			metrics.NodePoolLabel:     nodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.CapacityTypeLabel: nodeClaim.Labels[v1.CapacityTypeLabelKey],
			metrics.ZoneLabel:         nodeClaim.Labels[corev1.LabelTopologyZone],
		})
	}
	return reconcile.Result{}, nil

}

func (c *Controller) ensureTerminationGracePeriodTerminationTimeAnnotation(ctx context.Context, nodeClaim *v1.NodeClaim) error {
	// if the expiration annotation is already set, we don't need to do anything
	if _, exists := nodeClaim.Annotations[v1.NodeClaimTerminationTimestampAnnotationKey]; exists {
		return nil
	}

	// In Kubernetes, every object has a terminationGracePeriodSeconds, defaulted to and un-changeable from 0. There is an additional TerminationGracePeriodSeconds in the PodSpec which can be configured.
	// We use the kubernetes object TerminationGracePeriod to infer that the DeletionTimestamp is always equal to the time the NodeClaim is deleted.
	// This should not be confused with the NodeClaim.spec.terminationGracePeriod field introduced in Karpenter Custom Resources.
	if nodeClaim.Spec.TerminationGracePeriod != nil && !nodeClaim.DeletionTimestamp.IsZero() {
		terminationTime := nodeClaim.DeletionTimestamp.Add(nodeClaim.Spec.TerminationGracePeriod.Duration)
		if err := nodeclaimutils.PatchTerminationTimestampAnnotation(ctx, c.kubeClient, nodeClaim, terminationTime); err != nil {
			return client.IgnoreNotFound(err)
		}
		terminationTimeString := terminationTime.Format(time.RFC3339)
		log.FromContext(ctx).WithValues(v1.NodeClaimTerminationTimestampAnnotationKey, terminationTimeString).Info("annotated nodeclaim")
		c.recorder.Publish(terminatorevents.NodeClaimTerminationGracePeriodExpiring(nodeClaim, terminationTimeString))
	}

	return nil
}
