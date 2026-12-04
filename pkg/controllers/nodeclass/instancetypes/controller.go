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

// Package instancetypes publishes each NodeClass's instance types from the cloud provider into cluster state.
package instancetypes

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/awslabs/operatorpkg/serrors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/state"
)

// Resync is the floor on how often the controller recomputes each NodeClass's instance types, which bounds a change
// signal the provider missed, or a provider that emits none.
const Resync = time.Hour

// Controller is the instance type feed: it publishes each NodeClass's instance types from the provider into cluster
// state through the InstanceTypePublisher handle, with one workqueue keyed by NodeClass name. Every trigger enqueues,
// and nothing recomputes inline. controller-runtime never reconciles one key concurrently, so a slow recompute against
// an old NodeClass can't land after a newer one.
type Controller struct {
	provider    cloudprovider.CloudProvider
	nodeClasses *cluster.NodeClasses
	nodePools   *cluster.NodePoolState
	publisher   *cluster.InstanceTypePublisher
}

func NewController(provider cloudprovider.CloudProvider, nodeClasses *cluster.NodeClasses, nodePools *cluster.NodePoolState,
	publisher *cluster.InstanceTypePublisher) *Controller {
	return &Controller{provider: provider, nodeClasses: nodeClasses, nodePools: nodePools, publisher: publisher}
}

func (c *Controller) Name() string { return "nodeclass.instancetypes" }

// Reconcile recomputes the instance types of the NodeClasses named req.Name, one of each kind. It publishes a
// NodeClass's set once the provider reports it for the NodeClass's current generation; otherwise it keeps the set
// cluster state holds and requeues with backoff. The provider's I/O runs outside every store's lock; only the publish
// takes them, one entry at a time.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var errs []error
	requeue := false
	for _, ref := range c.nodeClasses.Refs(req.Name) {
		retry, err := c.reconcile(ctx, ref)
		if err != nil {
			errs = append(errs, err)
		}
		requeue = requeue || retry
	}
	if len(errs) > 0 {
		return reconcile.Result{}, errors.Join(errs...)
	}
	if requeue {
		return reconcile.Result{Requeue: true}, nil //nolint:staticcheck // backoff from the rate limiter until the provider observes the NodeClass, or the published generation's write stops conflicting
	}
	return reconcile.Result{RequeueAfter: Resync}, nil //storelint:poll the cloud provider's instance types
}

// reconcile publishes the instance types of the NodeClass ref names, and returns whether to requeue.
func (c *Controller) reconcile(ctx context.Context, ref v1.NodeClassReference) (bool, error) {
	// The entry, read with a copy before the provider is, is what the published generation's write is conditioned on:
	// a NodeClass that changes meanwhile conflicts it, and the change, which also enqueues the NodeClass, recomputes.
	nc, ok := c.nodeClasses.Get(ref)
	// The provider is asked only about a NodeClass a NodePool references.
	if !ok || nc.Derived.NodePools == 0 {
		return requeueOnConflict(c.publisher.Drop(ref))
	}
	set, err := c.provider.InstanceTypes(ctx, nc.Object.DeepCopyObject().(client.Object))
	if err != nil {
		return false, serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodeClass", ref.Name, "kind", ref.Kind)
	}
	if set.ObservedGeneration != nc.Object.GetGeneration() {
		log.FromContext(ctx).V(1).WithValues("NodeClass", ref.Name, "kind", ref.Kind, "generation", nc.Object.GetGeneration(),
			"observed-generation", set.ObservedGeneration).Info("waiting for the provider to observe the nodeclass")
		return true, nil
	}
	return requeueOnConflict(c.publisher.Publish(ref, &nc, set))
}

// requeueOnConflict requeues on a conflict or a NotFound of the published generation's write: the NodeClass changed,
// and the reconcile recomputes from it as it is now.
func requeueOnConflict(err error) (bool, error) {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, err
}

// Register wakes the controller on each NodeClass's object and on whether a NodePool references it, and on the
// provider's out-of-band changes. It reads the NodePools' count of each NodeClass's references, so it waits for the
// NodePool store.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodeClasses.Source(func(_ v1.NodeClassReference, e cluster.NodeClassEntry) any {
			return nodeClassInputs{ResourceVersion: e.Object.GetResourceVersion(), Referenced: e.Derived.NodePools > 0}
		})).
		WatchesRawSource(everyNodeClass{changes: c.provider.InstanceTypeChanges(), nodeClasses: c.nodeClasses}).
		WatchesRawSource(state.Requires(c.nodePools)).
		WithOptions(controller.Options{
			RateLimiter:             reasonable.RateLimiter(),
			MaxConcurrentReconciles: 10,
		}).
		Complete(c)
}

// nodeClassInputs are what the controller recomputes a NodeClass's instance types on: its object's version, which
// changes with its spec and its status, and whether a NodePool references it.
type nodeClassInputs struct {
	ResourceVersion string
	Referenced      bool
}

// everyNodeClass is the provider's change source, with a request with an empty name enqueued as each NodeClass cluster
// state holds, so that each is reconciled under its own key.
type everyNodeClass struct {
	changes     source.TypedSource[reconcile.Request]
	nodeClasses *cluster.NodeClasses
}

func (e everyNodeClass) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return e.changes.Start(ctx, everyNodeClassQueue{TypedRateLimitingInterface: queue, nodeClasses: e.nodeClasses})
}

type everyNodeClassQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	nodeClasses *cluster.NodeClasses
}

func (q everyNodeClassQueue) Add(r reconcile.Request) {
	if r.Name != "" {
		q.TypedRateLimitingInterface.Add(r)
		return
	}
	for ref := range q.nodeClasses.List() {
		q.TypedRateLimitingInterface.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
	}
}
