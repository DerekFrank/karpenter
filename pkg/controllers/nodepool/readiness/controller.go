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

package readiness

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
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
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/controllers/nodepool/internal/nodeclasses"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
)

// Controller for the resource
type Controller struct {
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	clock         clock.Clock
	// nodePools are the NodePools it sets NodeClassReady on, and nodeClasses their NodeClasses.
	nodePools   *clusternodepool.Store
	nodeClasses *nodeclass.Stores
}

// writer is the client the controller writes NodePools' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

// NewController returns the NodePool readiness controller, which reads the NodePools from nodePools and their
// NodeClasses from nodeClasses.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, nodePools *clusternodepool.Store,
	nodeClasses *nodeclass.Stores) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		clock:         clk,
		nodePools:     nodePools,
		nodeClasses:   nodeClasses,
	}
}

func (c *Controller) Name() string {
	return "nodepool.readiness"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodePool is a copy of the store's, which the controller patches.
	e, ok := c.nodePools.Get(req.Name)
	if !ok || !nodepoolutils.IsManaged(e.Object, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	nodePool := e.Object
	stored := nodePool.DeepCopy()

	nodeClass, supported, found := nodeclasses.Of(c.nodeClasses, nodePool)
	// Ignore NodePools which aren't using a supported NodeClass
	if !supported {
		return reconcile.Result{}, nil
	}
	switch {
	case !found:
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeNodeClassReady, "NodeClassNotFound", "NodeClass not found on cluster")
	case !nodeClass.GetDeletionTimestamp().IsZero():
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeNodeClassReady, "NodeClassTerminating", "NodeClass is Terminating")
	default:
		c.setReadyCondition(nodePool, nodeClass)
	}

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

func (c *Controller) setReadyCondition(nodePool *v1.NodePool, nodeClass status.Object) {
	// The NodeClass is the store's own: WithObservedOnly keeps StatusConditions() from initializing conditions on it.
	ready := nodeClass.StatusConditions(status.WithObservedOnly()).Get(status.ConditionReady)
	if ready.IsUnknown() {
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeNodeClassReady, "NodeClassReadinessUnknown", "Node Class Readiness Unknown")
	} else if ready.IsFalse() {
		nodePool.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeNodeClassReady, ready.Reason, ready.Message)
	} else {
		nodePool.StatusConditions(status.WithClock(c.clock)).SetTrue(v1.ConditionTypeNodeClassReady)
	}
}

// condition is a status condition as the controller reads it, to set NodeClassReady again if something else changed it,
// or from the NodeClass's Ready.
//
// +state:equal
type condition struct {
	Status             metav1.ConditionStatus
	Reason             string
	Message            string
	ObservedGeneration int64
}

func conditionOf(cond *status.Condition) condition {
	if cond == nil {
		return condition{}
	}
	return condition{Status: cond.Status, Reason: cond.Reason, Message: cond.Message, ObservedGeneration: cond.ObservedGeneration}
}

// nodePoolReadiness is what the controller reads of a NodePool's entry: whether it's managed, the NodeClass it names,
// its generation, which the controller stamps NodeClassReady at, and the condition it sets.
//
// +state:equal
type nodePoolReadiness struct {
	Managed    bool
	NodeClass  v1.NodeClassReference
	Generation int64
	Ready      condition
}

// nodeClassReadiness is what the controller reads of a NodeClass's entry: whether it exists and is deleting, and its
// Ready condition.
//
// +state:equal
type nodeClassReadiness struct {
	Exists   bool
	Deleting bool
	Ready    condition
}

// nodePoolChanges is the NodePool store narrowed to nodePoolReadiness, so that the NodePool's other status updates,
// such as its usage, don't wake it.
func (c *Controller) nodePoolChanges() source.SyncingSource {
	return c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) nodePoolReadiness {
		return nodePoolReadiness{
			Managed:    nodepoolutils.IsManaged(e.Object, c.cloudProvider),
			NodeClass:  lo.FromPtr(e.Object.Spec.Template.Spec.NodeClassRef),
			Generation: e.Object.GetGeneration(),
			// WithObservedOnly keeps StatusConditions() from initializing conditions on the store's object.
			Ready: conditionOf(e.Object.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeNodeClassReady)),
		}
	}))
}

// nodeClassChanges wakes the NodePools of each NodeClass whose nodeClassReadiness changes.
func (c *Controller) nodeClassChanges() source.SyncingSource {
	return nodeclasses.Source(c.nodeClasses, c.nodePools.Reader, func(_ v1.NodeClassReference, e nodeclass.Entry) nodeClassReadiness {
		if e.Object == nil {
			return nodeClassReadiness{}
		}
		ready, _ := lo.Find(e.Object.GetConditions(), func(cond status.Condition) bool { return cond.Type == status.ConditionReady })
		return nodeClassReadiness{Exists: true, Deleting: !e.Object.GetDeletionTimestamp().IsZero(), Ready: conditionOf(&ready)}
	})
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodePoolChanges()).
		WatchesRawSource(c.nodeClassChanges()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}
