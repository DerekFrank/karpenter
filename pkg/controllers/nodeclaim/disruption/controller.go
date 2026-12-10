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

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"go.uber.org/multierr"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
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
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/controllers/internal/mapped"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/result"
)

type nodeClaimReconciler interface {
	Reconcile(context.Context, *v1.NodePool, *v1.NodeClaim) (reconcile.Result, error)
}

// Controller is a disruption controller that adds StatusConditions to nodeclaims when they meet certain disruption conditions
// e.g. When the NodeClaim has become empty, then it is marked as "Empty" in the StatusConditions
type Controller struct {
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	// nodeClaims are the NodeClaims it sets the conditions of, nodePools their NodePools, and nodeClasses their
	// NodeClasses, whose changes wake them.
	nodeClaims  *clusternodeclaim.Store
	nodePools   *clusternodepool.Store
	nodeClasses *nodeclass.Stores

	drift         *Drift
	consolidation *Consolidation
}

// writer is the client the controller writes NodeClaims' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

// NewController constructs a nodeclaim disruption controller, which reads the NodeClaims from nodeClaims, their NodePools
// from nodePools, and wakes a NodeClaim on its NodeClass's changes in nodeClasses. Note that every sub-controller has a
// dependency on its nodepool. Disruption mechanisms that don't depend on the nodepool (like expiration), should live
// elsewhere.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, instanceTypes *instancetype.Stores,
	nodeClaims *clusternodeclaim.Store, nodePools *clusternodepool.Store, nodeClasses *nodeclass.Stores) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodeClaims:    nodeClaims,
		nodePools:     nodePools,
		nodeClasses:   nodeClasses,
		drift:         &Drift{clock: clk, cloudProvider: cloudProvider, instanceTypes: instanceTypes},
		consolidation: &Consolidation{clock: clk},
	}
}

// Reconcile executes a control loop for the resource
func (c *Controller) Name() string {
	return "nodeclaim.disruption"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodeClaim is a copy of the store's, which the controller patches.
	e, ok := c.nodeClaims.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	nodeClaim := e.Object
	if nodeClaim.Status.NodeName != "" {
		ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("Node", klog.KRef("", nodeClaim.Status.NodeName)))
	}

	if !nodeclaimutils.IsManaged(nodeClaim, c.cloudProvider) || !nodeClaim.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}

	stored := nodeClaim.DeepCopy()
	nodePoolName, ok := nodeClaim.Labels[v1.NodePoolLabelKey]
	if !ok {
		return reconcile.Result{}, nil
	}
	// The NodePool is a copy of the store's: drift and consolidation only read it.
	np, ok := c.nodePools.Get(nodePoolName)
	if !ok {
		return reconcile.Result{}, nil
	}
	results, errs := c.runReconcilers(ctx, np.Object, nodeClaim)
	if !equality.Semantic.DeepEqual(stored, nodeClaim) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the status condition list
		if err := c.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
			if errors.IsConflict(err) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}
	if errs != nil {
		return reconcile.Result{}, errs
	}
	return result.Min(results...), nil
}

// nodePoolSpec is what drift and consolidation read of a NodePool's entry: whether it's managed, its spec, through its
// generation, and its hash annotations, which nodepool.hash sets after a spec change or a hash version bump.
//
// +state:equal
type nodePoolSpec struct {
	Managed     bool
	Generation  int64
	Hash        string
	HashVersion string
}

// nodeClaimChanges wakes a NodeClaim on each change of its object.
func (c *Controller) nodeClaimChanges() source.SyncingSource {
	return c.nodeClaims.Source(state.ObjectSubset(c.nodeClaims.Reader))
}

// nodePoolChanges wakes the NodeClaims of each NodePool that appears, goes, or whose nodePoolSpec changes: a status
// update, such as nodepool.counter's on every NodeClaim change, doesn't wake them. The NodeClaims are those the NodeClaim
// store's index by NodePool label holds when the NodePool wakes, which holds them after the NodePool's gone too.
func (c *Controller) nodePoolChanges() source.SyncingSource {
	return mapped.Source(c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) nodePoolSpec {
		return nodePoolSpec{
			Managed:     nodepoolutils.IsManaged(e.Object, c.cloudProvider),
			Generation:  e.Object.Generation,
			Hash:        e.Object.Annotations[v1.NodePoolHashAnnotationKey],
			HashVersion: e.Object.Annotations[v1.NodePoolHashVersionAnnotationKey],
		}
	})), func(r reconcile.Request) []reconcile.Request {
		var reqs []reconcile.Request
		for name := range clusternodeclaim.ByNodePool.List(c.nodeClaims.Reader, r.Name, client.UnsafeDisableDeepCopy) {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
		return reqs
	})
}

// nodeClassChanges wakes the NodeClaims of each NodeClass that appears, goes, or changes: drift reads the NodeClass's
// status as well as its spec, such as the images, subnets and security groups it resolves, so every NodeClass update
// wakes its NodeClaims, those whose nodeClassRef names a NodeClass of its name, of a kind the provider supports, through
// the NodeClaims' index of it (clusternodeclaim.ByNodeClass).
func (c *Controller) nodeClassChanges() source.SyncingSource {
	return mapped.Source(nodeclass.NamedSource(c.nodeClasses, func(_ v1.NodeClassReference, e nodeclass.Entry) state.Object[status.Object] {
		return state.Object[status.Object]{Object: e.Object}
	}), func(r reconcile.Request) []reconcile.Request {
		var reqs []reconcile.Request
		for _, k := range c.nodeClasses.Kinds() {
			for name := range clusternodeclaim.ByNodeClass.List(c.nodeClaims.Reader, k.Ref(r.Name), client.UnsafeDisableDeepCopy) {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
			}
		}
		return reqs
	})
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodeClaimChanges()).
		WatchesRawSource(c.nodePoolChanges()).
		WatchesRawSource(c.nodeClassChanges()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}

func (c *Controller) runReconcilers(
	ctx context.Context,
	np *v1.NodePool,
	nc *v1.NodeClaim,
) ([]reconcile.Result, error) {
	reconcilers := []nodeClaimReconciler{c.drift}
	// NodeClaims belonging to static NodePools are never eligible for consolidation, so we shouldn't mark them as consolidatable
	if np.Spec.Replicas == nil {
		reconcilers = append(reconcilers, c.consolidation)
	}
	results := make([]reconcile.Result, 0, len(reconcilers))
	var errs error
	for _, r := range reconcilers {
		res, err := r.Reconcile(ctx, np, nc)
		errs = multierr.Append(errs, err)
		results = append(results, res)
	}
	return results, errs
}
