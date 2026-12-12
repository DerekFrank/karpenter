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

package counter

import (
	"context"
	"sync"
	"time"

	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// MinPatchInterval is the least time between two of the controller's status patches of a NodePool. A NodePool's usage
// changes with every NodeClaim launched, registered or deleted, and each patch is a NodePool update that every
// controller watching NodePools reconciles, so a NodePool's changes within the interval coalesce into one patch at its
// end. The status the controller publishes is at most MinPatchInterval behind its usage, as it was when the controller
// polled each NodePool at this interval; a NodePool whose usage doesn't change is never reconciled.
var MinPatchInterval = 5 * time.Second

// Controller for the resource
type Controller struct {
	clock clock.Clock
	// kubeClient only writes: NodePools are read through nodePools.
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	nodePools     *clusternodepool.Store
	// patched is when the controller last patched each NodePool's status, by name, which paces its patches
	// (MinPatchInterval). A NodePool's is dropped once cluster state doesn't hold it.
	patched sync.Map // map[string]time.Time
}

var BaseResources = corev1.ResourceList{
	corev1.ResourceCPU:              resource.MustParse("0"),
	corev1.ResourceMemory:           resource.MustParse("0"),
	corev1.ResourcePods:             resource.MustParse("0"),
	corev1.ResourceEphemeralStorage: resource.MustParse("0"),
	resources.Node:                  resource.MustParse("0"),
}

type writer interface {
	client.Writer
	client.StatusClient
}

// NewController is a constructor. The controller reconciles a NodePool when it's created and whenever its fields
// change, and patches its status at most once per MinPatchInterval.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, nodePools *clusternodepool.Store) *Controller {
	return &Controller{
		clock:         clk,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodePools:     nodePools,
	}
}

// Reconcile a control loop for the resource
func (c *Controller) Name() string {
	return "nodepool.counter"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodePool is the store's own, which the controller only reads: it patches a copy. Its usage is what its
	// NodeClaims count, without the permits for NodeClaims about to be created.
	nodePool, ok := c.nodePools.Get(req.Name, state.WithoutPermits())
	if !ok {
		c.patched.Delete(req.Name)
		return reconcile.Result{}, nil
	}
	if !nodepoolutils.IsManaged(nodePool.Object, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	status := statusOf(nodePool)
	if equality.Semantic.DeepEqual(status, published{Resources: nodePool.Object.Status.Resources, Nodes: nodePool.Object.Status.Nodes}) {
		return reconcile.Result{}, nil
	}
	// A patch within MinPatchInterval of the last waits for its end, when the reconcile publishes the status as it is
	// then: the changes meanwhile, each of which wakes the NodePool again, coalesce into it.
	now := c.clock.Now()
	if last, ok := c.patched.Load(req.Name); ok {
		if wait := last.(time.Time).Add(MinPatchInterval).Sub(now); wait > 0 {
			return reconcile.Result{RequeueAfter: wait}, nil //statelint:deadline the end of the NodePool's patch interval
		}
	}
	patched := nodePool.Object.DeepCopy()
	patched.Status.Resources = status.Resources
	patched.Status.Nodes = status.Nodes
	if err := c.kubeClient.Status().Patch(ctx, patched, client.MergeFrom(nodePool.Object)); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	c.patched.Store(req.Name, now)
	return reconcile.Result{}, nil
}

// published is what the controller writes of a NodePool's status.
//
// +state:equal
type published struct {
	Resources corev1.ResourceList
	Nodes     *int64
}

// statusOf returns the status the controller publishes for a NodePool, of its entry read WithoutPermits: its Usage over
// BaseResources, the status.capacity of each NodeClaim that isn't deleting and one resources.Node each, and its node
// count.
func statusOf(nodePool clusternodepool.Entry) published {
	res := lo.Assign(BaseResources, nodePool.Derived.Usage.Resources)
	nodes := res[resources.Node]
	return published{Resources: res, Nodes: new(nodes.Value())}
}

// wakeInputs is what Reconcile reads of a NodePool's entry: whether it's managed, its Usage, and the status it
// publishes from it. The status terms reconcile a NodePool whose status something else wrote. The Source compares
// Usage with and without permits, and Reconcile reads it without, so a NodeClaim that launches as it was permitted,
// which moves only the value without permits, wakes it.
//
// +state:equal
type wakeInputs struct {
	managed bool
	usage   corev1.ResourceList
	status  published
}

// wakes is the NodePool store narrowed to wakeInputs.
func (c *Controller) wakes() source.SyncingSource {
	return c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) wakeInputs {
		return wakeInputs{
			managed: nodepoolutils.IsManaged(e.Object, c.cloudProvider),
			usage:   e.Derived.Usage.Resources,
			status:  published{Resources: e.Object.Status.Resources, Nodes: e.Object.Status.Nodes},
		}
	}))
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		// wakes reconciles every NodePool it holds, then a NodePool whenever it's created, its usage changes, its
		// status as published changes, or it becomes managed or unmanaged, and holds off reconciling until the usage
		// counts every NodeClaim, so that the status is never patched with a partial count. Reconcile skips the
		// NodePools of other cloud providers.
		WatchesRawSource(c.wakes()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}
