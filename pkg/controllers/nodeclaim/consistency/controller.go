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

package consistency

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"fmt"
	"time"

	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"github.com/patrickmn/go-cache"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

type Controller struct {
	clock         clock.Clock
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	checks        []Check
	recorder      events.Recorder
	lastScanned   *cache.Cache
	// nodeClaims are the NodeClaims it checks, each with its Node, and nodes find a NodeClaim's Nodes by its
	// providerID.
	nodeClaims *clusternodeclaim.Store
	nodes      *clusternode.Store
}

// writer is the client the controller writes NodeClaims' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

type Issue string

type Check interface {
	// Check performs the consistency check, this should return a list of slice discovered, or an empty
	// slice if no issues were found
	Check(context.Context, *corev1.Node, *v1.NodeClaim) ([]Issue, error)
}

// scanPeriod is how often we inspect and report issues that are found.
const scanPeriod = 10 * time.Minute

// NewController returns the NodeClaim consistency controller, which reconciles a NodeClaim when it launches and when
// its Node registers, as the NodeClaim store records them.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, recorder events.Recorder,
	nodeClaims *clusternodeclaim.Store, nodes *clusternode.Store) *Controller {
	return &Controller{
		nodeClaims:    nodeClaims,
		nodes:         nodes,
		clock:         clk,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		recorder:      recorder,
		lastScanned:   cache.New(scanPeriod, 1*time.Minute),
		checks: []Check{
			NewNodeShape(),
		},
	}
}

func (c *Controller) Name() string {
	return "nodeclaim.consistency"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodeClaim is a copy of the store's, which the controller patches.
	e, ok := c.nodeClaims.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	nodeClaim := e.Object
	if nodeClaim.Status.NodeName != "" {
		ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("Node", klog.KRef("", nodeClaim.Status.NodeName)))
	}

	if !nodeclaimutils.IsManaged(nodeClaim, c.cloudProvider) {
		return reconcile.Result{}, nil
	}
	if nodeClaim.Status.ProviderID == "" {
		return reconcile.Result{}, nil
	}

	stored := nodeClaim.DeepCopy()
	// If we get an event before we should check for consistency checks, we ignore and wait
	if lastTime, ok := c.lastScanned.Get(string(nodeClaim.UID)); ok {
		if lastTime, ok := lastTime.(time.Time); ok {
			remaining := scanPeriod - c.clock.Since(lastTime)
			return reconcile.Result{RequeueAfter: remaining}, nil //statelint:poll the Node's consistency with its NodeClaim, re-checked and re-reported each scan period
		}
		// the above should always succeed
		return reconcile.Result{RequeueAfter: scanPeriod}, nil //statelint:poll the Node's consistency with its NodeClaim, re-checked and re-reported each scan period
	}
	c.lastScanned.SetDefault(string(nodeClaim.UID), c.clock.Now())

	// We assume the invariant that there is a single node for a single nodeClaim. If this invariant is violated,
	// then we assume this is bubbled up through the nodeClaim lifecycle controller and don't perform consistency checks
	node, err := nodeclaimutils.NodeForNodeClaimFrom(c.nodes.Reader, nodeClaim)
	if err != nil {
		return reconcile.Result{}, nodeclaimutils.IgnoreDuplicateNodeError(nodeclaimutils.IgnoreNodeNotFoundError(err))
	}
	if err = c.checkConsistency(ctx, nodeClaim, node); err != nil {
		return reconcile.Result{}, err
	}
	if !equality.Semantic.DeepEqual(stored, nodeClaim) {
		// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
		// can cause races due to the fact that it fully replaces the list on a change
		// Here, we are updating the status condition list
		if err = c.kubeClient.Status().Patch(ctx, nodeClaim, client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); client.IgnoreNotFound(err) != nil {
			if errors.IsConflict(err) {
				return reconcile.Result{Requeue: true}, nil
			}
			return reconcile.Result{}, err
		}
	}
	return reconcile.Result{RequeueAfter: scanPeriod}, nil //statelint:poll the Node's consistency with its NodeClaim, re-checked and re-reported each scan period
}

func (c *Controller) checkConsistency(ctx context.Context, nodeClaim *v1.NodeClaim, node *corev1.Node) error {
	hasIssues := false
	for _, check := range c.checks {
		issues, err := check.Check(ctx, node, nodeClaim)
		if err != nil {
			return fmt.Errorf("checking node with %T, %w", check, err)
		}
		for _, issue := range issues {
			log.FromContext(ctx).Info("failed consistency check", "issue", string(issue))
			c.recorder.Publish(FailedConsistencyCheckEvent(nodeClaim, string(issue)))
		}
		hasIssues = hasIssues || (len(issues) > 0)
	}
	// If status condition for consistent state is not true and no issues are found, set the status condition to true
	if !nodeClaim.StatusConditions().IsTrue(v1.ConditionTypeConsistentStateFound) && !hasIssues {
		nodeClaim.StatusConditions(status.WithClock(c.clock)).SetTrue(v1.ConditionTypeConsistentStateFound)
	}
	// If there are issues then set the status condition for consistent state as false
	if hasIssues {
		nodeClaim.StatusConditions(status.WithClock(c.clock)).SetFalse(v1.ConditionTypeConsistentStateFound, "ConsistencyCheckFailed", "Consistency Check Failed")
	}
	return nil
}

// checked is what starts a NodeClaim's checks, which then repeat each scan period: its providerID, once it launches,
// and its Node, once it registers.
//
// +state:equal
type checked struct {
	ProviderID string
	Node       string
}

// launches is the NodeClaim store narrowed to checked, so that a NodeClaim's status updates and the pods on its Node
// don't wake it.
func (c *Controller) launches() source.SyncingSource {
	return c.nodeClaims.Source(state.SubsetOf(c.nodeClaims.Reader, func(_ string, e clusternodeclaim.Entry) checked {
		return checked{ProviderID: e.Object.Status.ProviderID, Node: clusternodeclaim.ViewOfNodeClaim(e).NodeName()}
	}))
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.launches()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}
