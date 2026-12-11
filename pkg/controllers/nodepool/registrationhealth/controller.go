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

package registrationhealth

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"

	"sigs.k8s.io/karpenter/pkg/operator/injection"

	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/controllers/nodepool/internal/nodeclasses"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
)

// Controller derives each NodePool's NodeRegistrationHealthy condition from the launch outcomes the NodeClaim
// lifecycle controller records for the NodePool's current spec. It's the condition's one writer, and writes nothing
// to the recorded outcomes.
type Controller struct {
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	// nodePools holds each NodePool's recorded launch outcomes, which go once the NodePool does, and nodeClasses their
	// NodeClasses.
	nodePools   *clusternodepool.Store
	nodeClasses *nodeclass.Stores
	clock       clock.Clock
}

// writer is the client the controller writes NodePools' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

// NewController returns the controller that sets each NodePool's NodeRegistrationHealthy condition, reading the
// NodePools from nodePools and their NodeClasses from nodeClasses.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, nodePools *clusternodepool.Store,
	nodeClasses *nodeclass.Stores) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodePools:     nodePools,
		nodeClasses:   nodeClasses,
		clock:         clk,
	}
}

func (c *Controller) Name() string {
	return "nodepool.registrationhealth"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodePool is a copy of the store's, which the controller patches.
	e, ok := c.nodePools.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	nodePool := e.Object

	// Ignore NodePools which aren't using a supported NodeClass, or whose NodeClass doesn't exist: the NodeClass
	// appearing wakes the NodePool.
	nodeClass, _, found := nodeclasses.Of(c.nodeClasses, nodePool)
	if !found {
		return reconcile.Result{}, nil
	}
	stored := nodePool.DeepCopy()

	// The outcomes count only for the spec they were recorded against, so a new NodePool or NodeClass spec has none.
	health := clusternodepool.RegistrationHealthOf(c.nodePools.Reader, nodePool, nodeClass.GetGeneration())
	switch health.Status {
	case clusternodepool.RegistrationHealthy:
		nodePool.StatusConditions(status.WithClock(c.clock)).SetTrue(v1.ConditionTypeNodeRegistrationHealthy)
	case clusternodepool.RegistrationUnhealthy:
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeNodeRegistrationHealthy, health.Reason, health.Message)
	default:
		// Without outcomes for the current spec, such as after a restart, a condition observed for the current spec
		// stands. A condition observed for an earlier spec, or none, is Unknown.
		if cond := nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy); cond == nil ||
			nodePool.Status.NodeClassObservedGeneration != nodeClass.GetGeneration() ||
			nodePool.Generation != cond.ObservedGeneration {
			nodePool.StatusConditions(status.WithClock(c.clock)).SetUnknown(v1.ConditionTypeNodeRegistrationHealthy)
		}
	}
	nodePool.Status.NodeClassObservedGeneration = nodeClass.GetGeneration()

	if !equality.Semantic.DeepEqual(stored, nodePool) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the status condition list
		if err := c.kubeClient.Status().Patch(ctx, nodePool, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
			if errors.IsConflict(err) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, err
		}
	}
	return reconcile.Result{}, nil
}

// registrations reconciles each NodePool at startup, on a NodePool spec change, and when a recorded outcome changes its
// health, and not on the NodePool's every status update. A NodePool that's gone takes its outcomes with it, and needs
// no reconcile.
func (c *Controller) registrations() source.SyncingSource {
	return clusternodepool.RegistrationSource(c.nodePools.Reader)
}

// written is what the controller writes of a NodePool's status: its NodeRegistrationHealthy condition, including the
// generation it's observed at, and the NodeClass generation it was set for.
//
// +state:equal
type written struct {
	Status                      metav1.ConditionStatus
	Reason                      string
	Message                     string
	ObservedGeneration          int64
	NodeClassObservedGeneration int64
}

// writes is the NodePool store narrowed to written, so that something else changing what the controller writes wakes
// the NodePool, and the reconcile sets it again, while the NodePool's other status updates, such as its usage, don't.
func (c *Controller) writes() source.SyncingSource {
	return c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) written {
		w := written{NodeClassObservedGeneration: e.Object.Status.NodeClassObservedGeneration}
		// WithObservedOnly keeps StatusConditions() from initializing conditions on the store's object.
		if cond := e.Object.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeNodeRegistrationHealthy); cond != nil {
			w.Status, w.Reason, w.Message, w.ObservedGeneration = cond.Status, cond.Reason, cond.Message, cond.ObservedGeneration
		}
		return w
	}))
}

// generation is what the controller reads of a NodeClass's entry: whether it exists, and its generation.
//
// +state:equal
type generation struct {
	Exists     bool
	Generation int64
}

// nodeClassSpecs wakes the NodePools of each NodeClass that appears, goes, or whose spec changes, which starts their
// health over, and not on the NodeClass's status.
func (c *Controller) nodeClassSpecs() source.SyncingSource {
	return nodeclasses.Source(c.nodeClasses, c.nodePools.Reader, func(_ v1.NodeClassReference, e nodeclass.Entry) generation {
		if e.Object == nil {
			return generation{}
		}
		return generation{Exists: true, Generation: e.Object.GetGeneration()}
	})
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.registrations()).
		WatchesRawSource(c.writes()).
		WatchesRawSource(c.nodeClassSpecs()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}
