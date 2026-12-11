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

// Package nodeoverlay reports each NodeOverlay's ValidationSucceeded condition: the validation the NodeOverlay
// evaluation in cluster state holds on its entry.
package nodeoverlay

import (
	"context"

	"github.com/awslabs/operatorpkg/status"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	clusternodeoverlay "sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/writer"
)

// Controller writes each NodeOverlay's ValidationSucceeded condition, its one writer. It only reports: cluster state
// applies the valid NodeOverlays whether or not this controller runs.
type Controller struct {
	clock      clock.Clock
	kubeClient writer.Client
	overlays   *clusternodeoverlay.Store
}

// NewController returns the controller that reports each NodeOverlay's ValidationSucceeded condition, which
// controllers.NewControllers adds with the NodeOverlay feature gate.
func NewController(clk clock.Clock, kubeClient writer.Client, overlays *clusternodeoverlay.Store) *Controller {
	return &Controller{clock: clk, kubeClient: kubeClient, overlays: overlays}
}

func (c *Controller) Name() string { return "nodeoverlay.status" }

// Reconcile sets the NodeOverlay's ValidationSucceeded condition from the validation the evaluation holds on its entry,
// once that validation is of the NodeOverlay's generation: the controller wakes again once the evaluation validates it.
// It patches the entry's object, so that the generation it compares is the one the evaluation read.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	e, ok := c.overlays.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	// A copy of the store's NodeOverlay, which the controller patches.
	overlay := e.Object.DeepCopy()
	validation := clusternodeoverlay.ValidationOf(e)
	if validation.Generation != overlay.Generation {
		return reconcile.Result{}, nil
	}
	stored := overlay.DeepCopy()
	if validation.Valid() {
		overlay.StatusConditions(status.WithClock(c.clock)).SetTrue(v1alpha1.ConditionTypeValidationSucceeded)
	} else {
		overlay.StatusConditions(status.WithClock(c.clock)).SetFalse(v1alpha1.ConditionTypeValidationSucceeded, validation.Reason, validation.Message)
	}
	if equality.Semantic.DeepEqual(stored, overlay) {
		return reconcile.Result{}, nil
	}
	// The optimistic lock keeps a merge patch of the conditions list from replacing another writer's conditions.
	if err := c.kubeClient.Status().Patch(ctx, overlay, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
		if errors.IsConflict(err) {
			return reconcile.Result{Requeue: true}, nil
		}
		return reconcile.Result{}, err
	}
	return reconcile.Result{}, nil
}

// validated is what this controller reads of a NodeOverlay's entry: its generation, and the evaluation's validation.
//
// +state:equal
type validated struct {
	Generation int64
	Validation clusternodeoverlay.Validation
}

// validations is the NodeOverlay store narrowed to validated: it reconciles each NodeOverlay at startup, on a spec
// change, and once the evaluation validates it, and not on its status patches. A NodeOverlay that's gone needs no
// condition.
func (c *Controller) validations() source.SyncingSource {
	return c.overlays.Source(karpenterstate.SubsetOf(c.overlays.Reader, func(_ string, e clusternodeoverlay.Entry) validated {
		return validated{Generation: e.Object.Generation, Validation: clusternodeoverlay.ValidationOf(e)}
	}))
}

// Register wakes the controller on each NodeOverlay whose generation or validation changes.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.validations()).
		Complete(c)
}
