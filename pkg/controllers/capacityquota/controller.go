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

// Package capacityquota enforces each CapacityQuota: it writes the quota cluster state counts against, the
// CapacityQuota's enforced-quota intent, from the CapacityQuota store.
package capacityquota

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster"
)

// Controller enforces each CapacityQuota as the CapacityQuota store holds it, reconciling the quotas the store's
// source enqueues. It writes only the enforced quota; cluster state's Derives count against it.
type Controller struct{ enforcement *cluster.QuotaEnforcement }

// NewController returns the controller that enforces each CapacityQuota, which controllers.NewControllers adds with
// the CapacityQuota feature gate.
func NewController(enforcement *cluster.QuotaEnforcement) *Controller {
	return &Controller{enforcement: enforcement}
}

func (c *Controller) Name() string { return "capacityquota" }

// Register wakes the controller on each CapacityQuota whose identity or spec changes.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.enforcement.Source()).
		Complete(c)
}

// Reconcile enforces the quota the request names, from the CapacityQuota store. An enforcement that conflicts, as the
// CapacityQuota changed while it built the quota, runs again.
func (c *Controller) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	if err := c.enforcement.Enforce(req.Name); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return reconcile.Result{Requeue: true}, nil
		}
		return reconcile.Result{}, err
	}
	return reconcile.Result{}, nil
}
