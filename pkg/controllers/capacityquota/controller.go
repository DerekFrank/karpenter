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

// Package capacityquota reports each CapacityQuota's SelectorValid condition: whether cluster state enforces the quota,
// which it derives from the CapacityQuota's spec.
package capacityquota

import (
	"context"

	clustercapacityquota "sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/operator/writer"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
)

// Reasons of the SelectorValid condition.
const (
	ReasonSelectorValid   = "SelectorValid"
	ReasonInvalidSelector = "InvalidSelector"
)

// Controller writes each CapacityQuota's SelectorValid condition, its one writer. It only reports: cluster state
// enforces the quota from the CapacityQuota's spec whether or not this controller runs.
type Controller struct {
	clock      clock.Clock
	kubeClient writer.Client
	quotas     *clustercapacityquota.Store
}

// NewController returns the controller that reports each CapacityQuota's SelectorValid condition, which
// controllers.NewControllers adds with the CapacityQuota feature gate.
func NewController(clk clock.Clock, kubeClient writer.Client, quotas *clustercapacityquota.Store) *Controller {
	return &Controller{clock: clk, kubeClient: kubeClient, quotas: quotas}
}

func (c *Controller) Name() string { return "capacityquota.status" }

// Reconcile sets the CapacityQuota's SelectorValid condition from its spec, by the same parse cluster state derives its
// enforced quota with. It patches a copy of the store's object.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	e, ok := c.quotas.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	// A copy of the store's CapacityQuota, which the controller changes and patches.
	capacityQuota := e.Object.DeepCopy()
	stored := capacityQuota.DeepCopy()
	condition := metav1.Condition{
		Type:               autoscalingv1beta1.SelectorValidCondition,
		Status:             metav1.ConditionTrue,
		Reason:             ReasonSelectorValid,
		ObservedGeneration: capacityQuota.Generation,
		LastTransitionTime: metav1.NewTime(c.clock.Now()),
	}
	if err := clustercapacityquota.SelectorError(capacityQuota); err != nil {
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, ReasonInvalidSelector, err.Error()
	}
	apimeta.SetStatusCondition(&capacityQuota.Status.Conditions, condition)
	if equality.Semantic.DeepEqual(stored, capacityQuota) {
		return reconcile.Result{}, nil
	}
	// The optimistic lock keeps a merge patch of the conditions list from replacing another writer's conditions.
	if err := c.kubeClient.Status().Patch(ctx, capacityQuota, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
		if errors.IsConflict(err) {
			return reconcile.Result{Requeue: true}, nil
		}
		return reconcile.Result{}, err
	}
	return reconcile.Result{}, nil
}

// validity is what this controller reads of a CapacityQuota's entry: its generation, and whether cluster state derived
// an enforced quota from it.
//
// +state:equal
type validity struct {
	Generation int64
	Valid      bool
}

// validities is the CapacityQuota store narrowed to validity: it reconciles each CapacityQuota at startup, on a spec
// change, and once its enforced quota is derived or dropped, and not on its status patches. A CapacityQuota that's gone
// needs no condition.
func (c *Controller) validities() source.SyncingSource {
	return c.quotas.Source(karpenterstate.SubsetOf(c.quotas.Reader, func(_ string, e clustercapacityquota.Entry) validity {
		return validity{Generation: e.Object.Generation, Valid: e.Derived.Enforced != nil}
	}))
}

// Register wakes the controller on each CapacityQuota whose generation or validity changes.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.validities()).
		Complete(c)
}
