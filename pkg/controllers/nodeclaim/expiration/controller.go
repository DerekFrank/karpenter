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

package expiration

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"strings"
	"time"

	"github.com/samber/lo"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/operator/injection"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/metrics"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// Expiration is a nodeclaim controller that deletes expired nodeclaims based on expireAfter
type Controller struct {
	clock         clock.Clock
	kubeClient    client.Writer
	cloudProvider cloudprovider.CloudProvider
	// nodeClaims are the NodeClaims it expires, and pods the pods bound to their Nodes, which the disruption metric
	// counts.
	nodeClaims *clusternodeclaim.Store
	pods       clusterpod.Reader
}

// NewController constructs the nodeclaim expiration controller, which reads the NodeClaims it expires from nodeClaims.
func NewController(clk clock.Clock, kubeClient client.Writer, cloudProvider cloudprovider.CloudProvider, nodeClaims *clusternodeclaim.Store,
	pods clusterpod.Reader) *Controller {
	return &Controller{
		clock:         clk,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodeClaims:    nodeClaims,
		pods:          pods,
	}
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodeClaim is the store's own, which the controller only reads: it deletes a copy.
	e, ok := c.nodeClaims.Get(req.Name, client.UnsafeDisableDeepCopy)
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
	if !nodeClaim.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}
	// From here there are three scenarios to handle:
	// 1. If ExpireAfter is not configured, exit expiration loop
	if nodeClaim.Spec.ExpireAfter.Duration == nil {
		return reconcile.Result{}, nil
	}
	expirationTime := nodeClaim.CreationTimestamp.Add(*nodeClaim.Spec.ExpireAfter.Duration)
	// 2. If the NodeClaim isn't expired leave the reconcile loop.
	if c.clock.Now().Before(expirationTime) {
		// Use t.Sub(clock.Now()) instead of time.Until() to ensure we're using the injected clock.
		return reconcile.Result{RequeueAfter: expirationTime.Sub(c.clock.Now())}, nil //statelint:deadline the NodeClaim's expireAfter
	}
	// 3. Otherwise, if the NodeClaim is expired we can forcefully expire the nodeclaim (by deleting it)
	if err := c.kubeClient.Delete(ctx, nodeClaim.DeepCopy()); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	// 4. The deletion timestamp has successfully been set for the NodeClaim, update relevant metrics.
	log.FromContext(ctx).V(1).Info("deleting expired nodeclaim")
	labels := map[string]string{
		metrics.ReasonLabel:              strings.ToLower(metrics.ExpiredReason),
		metrics.NodePoolLabel:            nodeClaim.Labels[v1.NodePoolLabelKey],
		metrics.CapacityTypeLabel:        nodeClaim.Labels[v1.CapacityTypeLabelKey],
		metrics.ConsolidationPolicyLabel: "",
		metrics.TerminationModeLabel:     nodeclaimutils.DisruptionTerminationMode(nodeClaim),
	}
	metrics.NodeClaimsDisruptedTotal.Inc(labels)
	// Pods that haven't started draining yet are still bound to the node, so the pod store holds the pre-disruption
	// state.
	metrics.PodsDisruptionInitiatedTotal.Add(float64(lo.CountBy(clusterpod.BoundTo(c.pods, nodeClaim.Status.NodeName), podutils.IsReschedulable)), labels)
	// The overlay serves the deletion once Delete returns, so a requeue reads the NodeClaim as deleting and counts no
	// expiry twice.
	return reconcile.Result{}, nil
}

func (c *Controller) Name() string {
	return "nodeclaim.expiration"
}

// expiry is what the controller reads of a NodeClaim's entry: whether it's deleting, and its expireAfter.
//
// +state:equal
type expiry struct {
	Deleting    bool
	Expires     bool
	ExpireAfter time.Duration
}

// expiries is the NodeClaim store narrowed to expiry: a NodeClaim's expireAfter changing or its deletion starting wakes
// it, and its other changes, such as its status, don't.
func (c *Controller) expiries() source.SyncingSource {
	return c.nodeClaims.Source(state.SubsetOf(c.nodeClaims.Reader, func(_ string, e clusternodeclaim.Entry) expiry {
		return expiry{
			Deleting:    !e.Object.DeletionTimestamp.IsZero(),
			Expires:     e.Object.Spec.ExpireAfter.Duration != nil,
			ExpireAfter: lo.FromPtr(e.Object.Spec.ExpireAfter.Duration),
		}
	}))
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.expiries()).
		Complete(c)
}
