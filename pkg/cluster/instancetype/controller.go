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

// Package instancetype holds the provider's instance types and offerings, by NodeClass, as the provider's offering
// source reports them: the stores that follow the source, and the controller that hands the source each
// NodeClass's newest version.
package instancetype

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/awslabs/operatorpkg/serrors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	controllerruntime "sigs.k8s.io/controller-runtime"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

// Timeout bounds each Observe of a NodeClass by the offering source, so that a hung provider can't hold a worker: a
// timeout is an error, which retries with backoff.
const Timeout = time.Minute

// Controller hands the provider's offering source each NodeClass's newest version, on each change of its object, and
// tells it of each NodeClass that's gone (cloudprovider.OfferingSource.Observe), with one workqueue keyed by NodeClass
// name. An Observe that returns an error retries with backoff; nothing polls, since what changes out of band the source
// notifies itself. controller-runtime never reconciles one key concurrently, so an Observe of an old NodeClass can't
// land after a newer one. It requeues, with backoff and without an error, a NodeClass whose status the Observe left
// lagging the generation it handed (NodeClassStatus.ObservedGeneration), as a provider still behind the spec, so that
// a provider whose catch-up the NodeClass's object doesn't show is asked again. It writes no store: the stores follow
// what the source reports.
type Controller struct {
	source      cloudprovider.OfferingSource
	nodeClasses *nodeclass.Stores
}

// NewController returns the controller that hands source the NodeClasses of nodeClasses.
func NewController(source cloudprovider.OfferingSource, nodeClasses *nodeclass.Stores) *Controller {
	return &Controller{source: source, nodeClasses: nodeClasses}
}

func (c *Controller) Name() string { return "nodeclass.offerings" }

// Reconcile hands the source the newest version of the NodeClass of each kind named req.Name, a copy of the store's,
// or nil for one that's gone, within Timeout each.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var errs []error
	lagging := false
	for _, ref := range nodeclass.Refs(c.nodeClasses, req.Name) {
		var nodeClass client.Object
		if e, ok := nodeclass.Get(c.nodeClasses, ref); ok {
			nodeClass = e.Object.DeepCopyObject().(client.Object)
		}
		if err := c.observe(ctx, ref, nodeClass); err != nil {
			errs = append(errs, serrors.Wrap(fmt.Errorf("observing nodeclass, %w", err), "NodeClass", ref.Name, "kind", ref.Kind))
			continue
		}
		if nodeClass != nil {
			st, ok := c.source.Statuses().Get(ref)
			lagging = lagging || (ok && st.UID == nodeClass.GetUID() && st.Generation == nodeClass.GetGeneration() && st.ObservedGeneration != st.Generation)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{Requeue: lagging}, nil //nolint:staticcheck // a lagging provider is asked again with backoff
}

// observe hands the source nodeClass within Timeout, and returns a panic of the provider's as an error.
func (c *Controller) observe(ctx context.Context, ref v1.NodeClassReference, nodeClass client.Object) (err error) {
	observed, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			log.FromContext(ctx).Error(fmt.Errorf("%v", r), "cloud provider panicked observing a nodeclass", "stacktrace", string(debug.Stack()))
			err = fmt.Errorf("cloud provider panicked, %v", r)
		}
	}()
	return c.source.Observe(observed, ref, nodeClass)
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

// Sources are what the controller wakes on: each NodeClass's object's version, which changes with its spec and its
// status.
func (c *Controller) Sources() []source.TypedSource[reconcile.Request] {
	var srcs []source.TypedSource[reconcile.Request]
	for _, src := range nodeclass.NamedSources(c.nodeClasses, func(_ v1.NodeClassReference, e nodeclass.Entry) resourceVersion {
		return resourceVersion{Version: e.Object.GetResourceVersion()}
	}) {
		srcs = append(srcs, src)
	}
	return srcs
}

// resourceVersion is what Sources reads of a NodeClass's entry: its object's resource version.
//
// +state:equal
type resourceVersion struct {
	Version string
}
