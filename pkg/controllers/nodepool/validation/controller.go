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

package validation

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
)

// Controller for the resource
type Controller struct {
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	clock         clock.Clock
	nodePools     *clusternodepool.Store
}

// writer is the client the controller writes NodePools' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

// NewController returns the NodePool validation controller, which reads the NodePools it validates from nodePools.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, nodePools *clusternodepool.Store) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		clock:         clk,
		nodePools:     nodePools,
	}
}

func (c *Controller) Name() string {
	return "nodepool.validation"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodePool is a copy of the store's, which the controller patches.
	e, ok := c.nodePools.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	nodePool := e.Object
	if !nodepoolutils.IsManaged(nodePool, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	stored := nodePool.DeepCopy()
	if err := nodePool.RuntimeValidate(ctx); err != nil {
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeValidationSucceeded, "NodePoolValidationFailed", err.Error())
	} else {
		nodePool.StatusConditions(status.WithClock(c.clock)).SetTrue(v1.ConditionTypeValidationSucceeded)
	}
	if !equality.Semantic.DeepEqual(stored, nodePool) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the status condition list
		if e := c.kubeClient.Status().Patch(ctx, nodePool, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(e) != nil {
			if errors.IsConflict(e) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, e
		}
	}
	return reconcile.Result{}, nil
}

// validated is what the controller reads of a NodePool's entry: whether it's managed, its spec, through its generation,
// and the condition it sets, including the generation it's observed at, so that a condition something else changed is
// set again.
//
// +state:equal
type validated struct {
	Managed            bool
	Generation         int64
	Status             metav1.ConditionStatus
	Reason             string
	Message            string
	ObservedGeneration int64
}

// validations is the NodePool store narrowed to validated, so that the NodePool's status updates, such as its usage,
// don't wake it.
func (c *Controller) validations() source.SyncingSource {
	return c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) validated {
		v := validated{Managed: nodepoolutils.IsManaged(e.Object, c.cloudProvider), Generation: e.Object.Generation}
		// WithObservedOnly keeps StatusConditions() from initializing conditions on the store's object.
		if cond := e.Object.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeValidationSucceeded); cond != nil {
			v.Status, v.Reason, v.Message, v.ObservedGeneration = cond.Status, cond.Reason, cond.Message, cond.ObservedGeneration
		}
		return v
	}))
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.validations()).
		WithOptions(controller.Options{MaxConcurrentReconciles: 10}).
		Complete(c)
}
