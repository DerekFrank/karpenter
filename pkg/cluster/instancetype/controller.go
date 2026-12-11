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

// Package instancetype holds the provider's instance types and offerings, by NodeClass, and the instance type feed that
// publishes each NodeClass's from the cloud provider into them.
package instancetype

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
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
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

// Resync is the floor on how often the controller recomputes each NodeClass's instance types, which bounds a change
// signal the provider missed, or a provider that emits none.
const Resync = time.Hour

// Timeout bounds each ask of the provider for a NodeClass's instance types, so that a hung provider can't hold the
// NodeClass pending, and every pass that waits on it: a timeout is a failed attempt.
const Timeout = time.Minute

// Controller is the instance type feed: it publishes each NodeClass's instance types from the provider into cluster
// state through its Publisher, which its Register claims the NodeClasses' published and attempted generations for, with
// one workqueue keyed by NodeClass name. Every trigger enqueues,
// and nothing recomputes inline. controller-runtime never reconciles one key concurrently, so a slow recompute against
// an old NodeClass can't land after a newer one.
//
//storelint:hydrator
type Controller struct {
	provider      cloudprovider.CloudProvider
	nodeClasses   *nodeclass.Stores
	instanceTypes *Stores
	// publisher is the handle of the instance types and offerings and of each NodeClass's published and attempted
	// generations, which Register builds.
	publisher *Publisher
}

// NewController returns the instance type feed of instanceTypes, from provider, for the NodeClasses of nodeClasses.
func NewController(provider cloudprovider.CloudProvider, nodeClasses *nodeclass.Stores, instanceTypes *Stores) *Controller {
	return &Controller{provider: provider, nodeClasses: nodeClasses, instanceTypes: instanceTypes}
}

func (c *Controller) Name() string { return "nodeclass.instancetypes" }

// Reconcile recomputes the instance types of the NodeClasses named req.Name, one of each kind. It publishes a
// NodeClass's set once the provider reports it for the NodeClass's current generation; otherwise it keeps the set
// cluster state holds and requeues with backoff. Either way it records the generation it attempted, so that the
// NodeClass is published or failed, and no longer pending. The provider's I/O runs outside every store's lock; only
// the publish takes them, one entry at a time. It asks about and polls every NodeClass the stores hold, whether or not
// a NodePool references it; a name no NodeClass has isn't polled.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var errs []error
	requeue, held := false, false
	for _, ref := range nodeclass.Refs(c.nodeClasses, req.Name) {
		r, err := c.reconcile(ctx, ref)
		if err != nil {
			errs = append(errs, err)
		}
		requeue = requeue || r.requeue
		held = held || r.held
	}
	if len(errs) > 0 {
		return reconcile.Result{}, errors.Join(errs...)
	}
	if requeue {
		return reconcile.Result{Requeue: true}, nil //nolint:staticcheck // backoff from the rate limiter until the provider observes the NodeClass, or a publish stops conflicting with the NodeClass's changes
	}
	if !held {
		return reconcile.Result{}, nil
	}
	return reconcile.Result{RequeueAfter: Resync}, nil //statelint:poll the cloud provider's instance types
}

// result is what reconciling one NodeClass decided: whether to requeue it, and whether the stores hold it.
type result struct {
	requeue bool
	held    bool
}

// reconcile publishes the instance types of the NodeClass ref names.
func (c *Controller) reconcile(ctx context.Context, ref v1.NodeClassReference) (result, error) {
	// The entry, read with a copy before the provider is, is what the published generation's write is conditioned on:
	// a NodeClass that changes meanwhile conflicts it, and the change, which also enqueues the NodeClass, recomputes.
	nc, ok := nodeclass.Get(c.nodeClasses, ref)
	if !ok {
		c.publisher.Drop(ref)
		return result{}, nil
	}
	generation := nc.Object.GetGeneration()
	set, err := c.ask(ctx, nc.Object.DeepCopyObject().(client.Object))
	if err != nil {
		// A failed attempt, a provider's panic among them, leaves the set the stores hold. The error requeues with
		// backoff.
		c.publisher.Attempt(ref, generation)
		return result{held: true}, serrors.Wrap(fmt.Errorf("getting instance types, %w", err), "NodeClass", ref.Name, "kind", ref.Kind)
	}
	if set.ObservedGeneration != generation {
		log.FromContext(ctx).V(1).WithValues("NodeClass", ref.Name, "kind", ref.Kind, "generation", generation,
			"observed-generation", set.ObservedGeneration).Info("waiting for the provider to observe the nodeclass")
		c.publisher.Attempt(ref, generation)
		return result{requeue: true, held: true}, nil
	}
	return requeueOnConflict(c.publisher.Publish(ref, &nc, set), true)
}

// ask returns the provider's instance types for nodeClass, within Timeout, and a panic of the provider's as an error,
// so that a NodeClass whose provider panics is attempted, and failed, rather than pending forever.
func (c *Controller) ask(ctx context.Context, nodeClass client.Object) (set cloudprovider.InstanceTypeSet, err error) {
	asked, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			log.FromContext(ctx).Error(fmt.Errorf("%v", r), "cloud provider panicked getting instance types", "stacktrace", string(debug.Stack()))
			err = fmt.Errorf("cloud provider panicked, %v", r)
		}
	}()
	return c.provider.InstanceTypes(asked, nodeClass)
}

// requeueOnConflict requeues on a conflict or a NotFound of the published generation's write: the NodeClass changed,
// and the reconcile recomputes from it as it is now.
func requeueOnConflict(err error, held bool) (result, error) {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return result{requeue: true, held: held}, nil
	}
	return result{held: held}, err
}

// Claim claims the holds of each NodeClass's published and attempted generations, which the controller publishes
// through, as Register does, for a feed reconciled without a manager, such as a benchmark's. A cluster state has one
// claimant of each: a second Claim or Register over it panics.
func (c *Controller) Claim() {
	var published, attempted []*nodeclass.GenerationHolds
	for _, k := range c.nodeClasses.Kinds() {
		published = append(published, nodeclass.Fields.Published.Holds(k.Store))
		attempted = append(attempted, nodeclass.Fields.Attempted.Holds(k.Store))
	}
	c.publisher = NewPublisher(c.instanceTypes, nodeclass.NewFeed(c.nodeClasses, published, attempted))
}

// Register claims the holds of each NodeClass's published and attempted generations, which the controller publishes
// through (Claim), and wakes the controller on its Sources.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	c.Claim()
	b := controllerruntime.NewControllerManagedBy(m).Named(c.Name())
	for _, src := range c.Sources() {
		b = b.WatchesRawSource(src)
	}
	return b.WithOptions(controller.Options{
		RateLimiter:             reasonable.RateLimiter(),
		MaxConcurrentReconciles: 10,
	}).Complete(c)
}

// Sources are what the controller wakes on: each NodeClass's object's version, which changes with its spec and its
// status, and the provider's out-of-band changes.
func (c *Controller) Sources() []source.TypedSource[reconcile.Request] {
	var srcs []source.TypedSource[reconcile.Request]
	for _, src := range nodeclass.NamedSources(c.nodeClasses, func(_ v1.NodeClassReference, e nodeclass.Entry) resourceVersion {
		return resourceVersion{Version: e.Object.GetResourceVersion()}
	}) {
		srcs = append(srcs, src)
	}
	return append(srcs, everyNodeClass{changes: c.provider.InstanceTypeChanges(), nodeClasses: c.nodeClasses})
}

// resourceVersion is what Sources reads of a NodeClass's entry: its object's resource version.
//
// +state:equal
type resourceVersion struct {
	Version string
}

// everyNodeClass is the provider's change source, with a request with an empty name enqueued as each NodeClass cluster
// state holds, so that each is reconciled under its own key.
type everyNodeClass struct {
	changes     source.TypedSource[reconcile.Request]
	nodeClasses *nodeclass.Stores
}

func (e everyNodeClass) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return e.changes.Start(ctx, everyNodeClassQueue{TypedRateLimitingInterface: queue, nodeClasses: e.nodeClasses})
}

type everyNodeClassQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	nodeClasses *nodeclass.Stores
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
	for ref := range nodeclass.List(q.nodeClasses) {
		add(reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
	}
}
