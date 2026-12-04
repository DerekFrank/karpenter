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

// Timeout bounds each ask of the provider for a NodeClass's instance types, so that a hung provider can't hold the
// NodeClass pending, and every pass that waits on it: a timeout is a failed attempt.
const Timeout = time.Minute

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
// cluster state holds and requeues with backoff. Either way it records the generation it attempted, so that the
// NodeClass is published or failed, and no longer pending. The provider's I/O runs outside every store's lock; only
// the publish takes them, one entry at a time. A name no NodePool's NodeClass has isn't polled: a NodePool coming to
// reference it enqueues it.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var errs []error
	requeue, referenced := false, false
	for _, ref := range c.nodeClasses.Refs(req.Name) {
		r, err := c.reconcile(ctx, ref)
		if err != nil {
			errs = append(errs, err)
		}
		requeue = requeue || r.requeue
		referenced = referenced || r.referenced
	}
	if len(errs) > 0 {
		return reconcile.Result{}, errors.Join(errs...)
	}
	if requeue {
		return reconcile.Result{Requeue: true}, nil //nolint:staticcheck // backoff from the rate limiter until the provider observes the NodeClass, or the intent writes stop conflicting
	}
	if !referenced {
		return reconcile.Result{}, nil
	}
	return reconcile.Result{RequeueAfter: Resync}, nil //storelint:poll the cloud provider's instance types
}

// result is what reconciling one NodeClass decided: whether to requeue it, and whether a NodePool references it.
type result struct {
	requeue    bool
	referenced bool
}

// reconcile publishes the instance types of the NodeClass ref names.
func (c *Controller) reconcile(ctx context.Context, ref v1.NodeClassReference) (result, error) {
	// The entry, read with a copy before the provider is, is what the published generation's write is conditioned on:
	// a NodeClass that changes meanwhile conflicts it, and the change, which also enqueues the NodeClass, recomputes.
	nc, ok := c.nodeClasses.Get(ref)
	// The provider is asked only about a NodeClass a NodePool references.
	if !ok || nc.Derived.NodePools == 0 {
		return requeueOnConflict(c.publisher.Drop(ref), false)
	}
	generation := nc.Object.GetGeneration()
	asked, cancel := context.WithTimeout(ctx, Timeout)
	set, err := c.provider.InstanceTypes(asked, nc.Object.DeepCopyObject().(client.Object))
	cancel()
	if err != nil {
		// A failed attempt leaves the set the stores hold. The error requeues with backoff.
		if err := c.publisher.Attempt(ref, generation); err != nil && !apierrors.IsConflict(err) {
			return result{referenced: true}, err
		}
		return result{referenced: true}, serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodeClass", ref.Name, "kind", ref.Kind)
	}
	if set.ObservedGeneration != generation {
		log.FromContext(ctx).V(1).WithValues("NodeClass", ref.Name, "kind", ref.Kind, "generation", generation,
			"observed-generation", set.ObservedGeneration).Info("waiting for the provider to observe the nodeclass")
		if err := c.publisher.Attempt(ref, generation); err != nil && !apierrors.IsConflict(err) {
			return result{referenced: true}, err
		}
		return result{requeue: true, referenced: true}, nil
	}
	return requeueOnConflict(c.publisher.Publish(ref, &nc, set), true)
}

// requeueOnConflict requeues on a conflict or a NotFound of an intent write: the NodeClass changed, and the reconcile
// recomputes from it as it is now.
func requeueOnConflict(err error, referenced bool) (result, error) {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return result{requeue: true, referenced: referenced}, nil
	}
	return result{referenced: referenced}, err
}

// Register wakes the controller on its Sources.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	b := controllerruntime.NewControllerManagedBy(m).Named(c.Name())
	for _, src := range c.Sources() {
		b = b.WatchesRawSource(src)
	}
	return b.WithOptions(controller.Options{
		RateLimiter:             reasonable.RateLimiter(),
		MaxConcurrentReconciles: 10,
	}).Complete(c)
}

// Sources are what the controller wakes on: each NodeClass's object and whether a NodePool references it, and the
// provider's out-of-band changes. It reads the NodePools' count of each NodeClass's references, so it waits for the
// NodePool store.
func (c *Controller) Sources() []source.TypedSource[reconcile.Request] {
	return []source.TypedSource[reconcile.Request]{
		c.nodeClasses.NamedSource(func(_ v1.NodeClassReference, e cluster.NodeClassEntry) any {
			return nodeClassInputs{ResourceVersion: e.Object.GetResourceVersion(), Referenced: e.Derived.NodePools > 0}
		}),
		everyNodeClass{changes: c.provider.InstanceTypeChanges(), nodeClasses: c.nodeClasses},
		state.Requires(c.nodePools),
	}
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
	q.each(r, q.TypedRateLimitingInterface.Add)
}

func (q everyNodeClassQueue) AddAfter(r reconcile.Request, after time.Duration) {
	q.each(r, func(r reconcile.Request) { q.TypedRateLimitingInterface.AddAfter(r, after) })
}

func (q everyNodeClassQueue) AddRateLimited(r reconcile.Request) {
	q.each(r, q.TypedRateLimitingInterface.AddRateLimited)
}

// each calls add with r, or, for a request with an empty name, with a request naming each NodeClass cluster state
// holds.
func (q everyNodeClassQueue) each(r reconcile.Request, add func(reconcile.Request)) {
	if r.Name != "" {
		add(r)
		return
	}
	for ref := range q.nodeClasses.List() {
		add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
	}
}
