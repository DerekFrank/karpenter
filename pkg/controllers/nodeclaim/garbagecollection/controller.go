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

package garbagecollection

import (
	"context"
	"time"

	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/reconciler"

	"github.com/awslabs/operatorpkg/singleton"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

type Controller struct {
	clock         clock.Clock
	kubeClient    client.Client
	cloudProvider cloudprovider.CloudProvider
	// nodeClaims are the managed NodeClaims, and nodes and nodesByProviderID the Nodes, which find a suspect NodeClaim's
	// Nodes by its providerID.
	nodeClaims        *clusternodeclaim.Store
	nodes             *clusternode.Store
	nodesByProviderID *clusternode.Index[string]
}

func NewController(c clock.Clock, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, nodeClaims *clusternodeclaim.Store,
	nodes *clusternode.Store, nodesByProviderID *clusternode.Index[string]) *Controller {
	return &Controller{
		clock:             c,
		kubeClient:        kubeClient,
		cloudProvider:     cloudProvider,
		nodeClaims:        nodeClaims,
		nodes:             nodes,
		nodesByProviderID: nodesByProviderID,
	}
}

func (c *Controller) Name() string {
	return "nodeclaim.garbagecollection"
}

func (c *Controller) Reconcile(ctx context.Context) (reconciler.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	// The NodeClaims are read before the cloud provider's instances, so that a NodeClaim launched after the cloud
	// provider listed its instances isn't a suspect. They're the store's own: a suspect is copied before it's deleted.
	var nodeClaims []*v1.NodeClaim
	for _, e := range c.nodeClaims.List(client.UnsafeDisableDeepCopy) {
		nodeClaims = append(nodeClaims, e.Object)
	}
	cloudProviderNodeClaims, err := c.cloudProvider.List(ctx)
	if err != nil {
		return reconciler.Result{}, err
	}
	cloudProviderNodeClaims = lo.Filter(cloudProviderNodeClaims, func(nc *v1.NodeClaim, _ int) bool {
		return nc.DeletionTimestamp.IsZero()
	})
	cloudProviderProviderIDs := sets.New[string](lo.Map(cloudProviderNodeClaims, func(nc *v1.NodeClaim, _ int) string {
		return nc.Status.ProviderID
	})...)
	// Only consider NodeClaims that are Registered since we don't want to fully rely on the CloudProvider
	// API to trigger deletion of the Node. Instead, we'll wait for our registration timeout to trigger
	nodeClaims = lo.FilterMap(nodeClaims, func(n *v1.NodeClaim, _ int) (*v1.NodeClaim, bool) {
		suspect := n.StatusConditions(status.WithObservedOnly()).Get(v1.ConditionTypeRegistered).IsTrue() &&
			n.DeletionTimestamp.IsZero() &&
			!cloudProviderProviderIDs.Has(n.Status.ProviderID)
		return lo.Ternary(suspect, n.DeepCopy(), nil), suspect
	})

	errs := make([]error, len(nodeClaims))
	workqueue.ParallelizeUntil(ctx, 20, len(nodeClaims), func(i int) {
		node, err := nodeclaimutils.NodeForNodeClaimFrom(c.nodesByProviderID, nodeClaims[i])
		// Ignore these errors since a registered NodeClaim should only have a NotFound node when
		// the Node was deleted out from under us and a Duplicate Node is an invalid state
		if nodeclaimutils.IgnoreDuplicateNodeError(nodeclaimutils.IgnoreNodeNotFoundError(err)) != nil {
			errs[i] = err
		}
		// We do a check on the Ready condition of the node since, even though the CloudProvider says the instance
		// is not around, we know that the kubelet process is still running if the Node Ready condition is true
		// Similar logic to: https://github.com/kubernetes/kubernetes/blob/3a75a8c8d9e6a1ebd98d8572132e675d4980f184/staging/src/k8s.io/cloud-provider/controllers/nodelifecycle/node_lifecycle_controller.go#L144
		if node != nil && nodeutils.GetCondition(node, corev1.NodeReady).Status == corev1.ConditionTrue {
			return
		}
		if err := c.kubeClient.Delete(ctx, nodeClaims[i]); err != nil {
			errs[i] = client.IgnoreNotFound(err)
			return
		}
		log.FromContext(ctx).WithValues(
			"NodeClaim", klog.KObj(nodeClaims[i]),
			"Node", klog.KRef("", nodeClaims[i].Status.NodeName),
			"provider-id", nodeClaims[i].Status.ProviderID,
		).V(1).Info("garbage collecting nodeclaim with no cloudprovider representation")
		labels := map[string]string{
			metrics.ReasonLabel:              metrics.GarbageCollectedReason,
			metrics.NodePoolLabel:            nodeClaims[i].Labels[v1.NodePoolLabelKey],
			metrics.CapacityTypeLabel:        nodeClaims[i].Labels[v1.CapacityTypeLabelKey],
			metrics.ConsolidationPolicyLabel: "",
			metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(nodeClaims[i]),
		}
		metrics.NodeClaimsDisruptedTotal.Inc(labels)
		// GC runs when the cloudprovider node is gone or NotReady; pod records may
		// linger or already be cleaned up. GetPods (via ReschedulablePods) skips the
		// empty-nodename case; any list error is logged and treated as zero pods.
		reschedulablePods, podErr := nodeutils.ReschedulablePods(ctx, c.kubeClient, nodeClaims[i].Status.NodeName)
		if podErr != nil {
			log.FromContext(ctx).V(1).Info("listing reschedulable pods for disruption metric", "error", podErr.Error())
		}
		metrics.PodsDisruptionInitiatedTotal.Add(float64(len(reschedulablePods)), labels)
	})
	if err = multierr.Combine(errs...); err != nil {
		return reconciler.Result{}, err
	}
	return reconciler.Result{RequeueAfter: time.Minute * 2}, nil //statelint:poll the cloud provider's instances
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(singleton.Source()).
		// The NodeClaims and their Nodes are read from the stores, so the controller runs only once they're whole: a
		// Node missing from a store that's still filling would leave its NodeClaim unprotected by its Ready condition.
		WatchesRawSource(karpenterstate.Requires(c.nodeClaims, c.nodes)).
		Complete(singleton.AsReconciler(c))
}
