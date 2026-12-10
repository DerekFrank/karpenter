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

package static

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"fmt"
	"math"

	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/api/resource"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"

	"sigs.k8s.io/karpenter/pkg/operator/injection"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

type Controller struct {
	cloudProvider cloudprovider.CloudProvider
	provisioner   *provisioning.Provisioner
	nodeClaims    *nodeclaim.Store
	nodePools     *clusternodepool.Store
	// replicas is the handle of what's held against the NodePools' NodeClaims counts, which the controller reserves the
	// NodeClaims it creates against.
	replicas *clusternodepool.Replicas
	// counts wakes the controller on each static NodePool's nodeCounts, built in Register.
	counts source.SyncingSource
}

// nodeCounts are what decide how many NodeClaims a static NodePool is short of: its active and deleting NodeClaims,
// both of which count against its node limit, the nodes reserved for NodeClaims being created, its replicas, its node
// limit, and whether it's Ready. The counts come from NodePools, which counts a NodeClaim until it's gone. Static is
// whether the NodePool is a static NodePool of the cloud provider, the only kind it has counts for.
//
// +state:equal
type nodeCounts struct {
	Static       bool
	NodeClaims   clusternodepool.NodeClaimCounts
	Replicas     int64
	HasNodeLimit bool
	NodeLimit    resource.Quantity
	Ready        bool
}

// nodeCountsOf is the nodeCounts of a static NodePool of the cloud provider, and the zero nodeCounts for any other.
func (c *Controller) nodeCountsOf(_ string, e clusternodepool.Entry) nodeCounts {
	np := e.Object
	if np == nil || !nodepoolutils.IsManaged(np, c.cloudProvider) || !nodepoolutils.IsStatic(np) {
		return nodeCounts{}
	}
	counts := nodeCounts{Static: true, NodeClaims: e.Derived.NodeClaims, Replicas: lo.FromPtr(np.Spec.Replicas)}
	counts.NodeLimit, counts.HasNodeLimit = np.Spec.Limits[resources.Node]
	// np.StatusConditions().Root() may mutate the NodePool, which the store shares, so the Ready condition is read
	// directly.
	if ready, ok := lo.Find(np.Status.Conditions, func(c status.Condition) bool { return c.Type == status.ConditionReady }); ok {
		counts.Ready = ready.IsTrue()
	}
	return counts
}

// NewController builds the static provisioning controller on the operator's one Provisioner, whose writes to the
// pod scheduling, nomination and buffer pod handles are the provisioner's own.
func NewController(cloudProvider cloudprovider.CloudProvider, nodeClaims *nodeclaim.Store, nodePools *clusternodepool.Store,
	replicas *clusternodepool.Replicas, provisioner *provisioning.Provisioner) *Controller {
	return &Controller{
		cloudProvider: cloudProvider,
		nodeClaims:    nodeClaims,
		nodePools:     nodePools,
		replicas:      replicas,
		provisioner:   provisioner,
	}
}

func (c *Controller) Name() string {
	return "static.provisioning"
}

// Reconcile creates the NodeClaims the static NodePool the request names is short of, read from a copy of the store's
// NodePool, since reading its root condition may change it.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	e, ok := c.nodePools.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	np := e.Object

	if !nodepoolutils.IsManaged(np, c.cloudProvider) || !np.StatusConditions().Root().IsTrue() || np.Spec.Replicas == nil || !np.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}

	nodePool, _ := c.nodePools.Get(np.Name, client.UnsafeDisableDeepCopy)
	runningNodeClaims := nodePool.Derived.NodeClaims.Active
	desiredReplicas := lo.FromPtr(np.Spec.Replicas)
	// Size down of replicas will be handled in deprovisioning controller to drain nodes and delete NodeClaims.
	// The active NodeClaims include those held for by name that are being created and don't exist yet: this
	// controller's own from an earlier reconcile, held until their NodeClaims count in their place (or, for a create
	// that failed ambiguously, until the hold expires), and replacements the disruption controller is creating. The
	// counts, including a hold expiring, and the node limit wake the controller when they change.
	if int64(runningNodeClaims) >= desiredReplicas {
		return reconcile.Result{}, nil
	}

	limit, ok := np.Spec.Limits[resources.Node]
	nodeLimit := lo.Ternary(ok, limit.Value(), int64(math.MaxInt64))
	// The shortfall read above can be stale by the time it reserves, such as once the disruption controller reserves a
	// replacement, so the reservation admits against replicas as well as the node limit.
	// Each reservation names the NodeClaim it holds for.
	reservations := c.replicas.ReserveReplicas(np.Name, desiredReplicas, nodeLimit)
	countNodeClaimsToProvision := len(reservations)

	if countNodeClaimsToProvision <= 0 {
		if e, _ := c.nodePools.Get(np.Name, client.UnsafeDisableDeepCopy); int64(e.Derived.NodeClaims.Active) < desiredReplicas {
			log.FromContext(ctx).Info("nodepool node limit reached")
		}
		return reconcile.Result{}, nil
	}

	log.FromContext(ctx).WithValues("current", runningNodeClaims, "desired", desiredReplicas, "provision-count", countNodeClaimsToProvision).
		Info("provisioning nodeclaims to satisfy replica count")

	nodeClaims := make([]*scheduling.NodeClaim, 0, countNodeClaimsToProvision)
	for _, reservation := range reservations {
		nct := scheduling.NewNodeClaimTemplate(np)
		nct.Name = reservation.NodeClaimName
		nodeClaims = append(nodeClaims, &scheduling.NodeClaim{
			NodeClaimTemplate: *nct,
			Reservation:       reservation.Hold,
		})
	}

	// Each created NodeClaim counts in its reservation's place. CreateNodeClaims releases the reservation of every
	// NodeClaim it didn't create, unless its create may have succeeded anyway, which leaves the reservation to expire.
	_, err := c.provisioner.CreateNodeClaims(ctx, nodeClaims, provisioning.WithReason(metrics.ProvisionedReason))
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("creating nodeclaims, %w", err)
	}
	return reconcile.Result{}, nil
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	// counts narrows the NodePool fields to the ones this controller decides on, so it reconciles a NodePool that may be
	// short of its replicas, or have room under its node limit again, and not one whose usage, capacity or health changed.
	c.counts = c.nodePools.Source(karpenterstate.SubsetOf(c.nodePools.Reader, c.nodeCountsOf))
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		// A NodePool appearing, its replicas, node limit or readiness changing, a NodeClaim starting to delete, going away
		// or being created, and a reservation ending, change its nodeCounts.
		WatchesRawSource(c.counts).
		WithOptions(controller.Options{MaxConcurrentReconciles: 10}).
		Complete(c)
}
