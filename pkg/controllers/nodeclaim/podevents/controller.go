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

package podevents

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"fmt"
	"time"

	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
)

// dedupeTimeout is 10 seconds to reduce the number of writes to the APIServer, since pod scheduling and deletion events are very frequent.
// The smaller this value is, the more writes Karpenter will make in a busy cluster. This timeout is intentionally smaller than the consolidation
// 15 second validation period, so that we can ensure that we invalidate consolidation commands that are decided while we're de-duping pod events.
const dedupeTimeout = 10 * time.Second

// Podevents is a nodeclaim controller that deletes adds the lastPodEvent status onto the nodeclaim
type Controller struct {
	clock         clock.Clock
	kubeClient    writer
	cloudProvider cloudprovider.CloudProvider
	// pods are the pods whose events it records, nodes their Nodes, and nodeClaims find the NodeClaim of a pod's Node
	// by its providerID.
	pods       *clusterpod.Store
	nodes      clusternode.Reader
	nodeClaims *clusternodeclaim.Store
}

// writer is the client the controller writes NodeClaims' status through.
type writer interface {
	client.Writer
	client.StatusClient
}

// NewController returns the pod events controller, which reads the pods from pods, their Nodes from nodes and the
// Nodes' NodeClaims from nodeClaims.
func NewController(clk clock.Clock, kubeClient writer, cloudProvider cloudprovider.CloudProvider, pods *clusterpod.Store,
	nodes clusternode.Reader, nodeClaims *clusternodeclaim.Store) *Controller {
	return &Controller{
		clock:         clk,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		pods:          pods,
		nodes:         nodes,
		nodeClaims:    nodeClaims,
	}
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	// The pod and its Node are the stores' own, which the controller only reads.
	pe, ok := c.pods.Get(req.NamespacedName, client.UnsafeDisableDeepCopy)
	if !ok {
		return reconcile.Result{}, nil
	}
	pod := pe.Object
	// If the pod doesn't have a node name, we don't know which node this pod refers to.
	// or if this is a daemonset
	if pod.Spec.NodeName == "" || podutils.IsOwnedByDaemonSet(pod) {
		return reconcile.Result{}, nil
	}

	ne, ok := c.nodes.Get(pod.Spec.NodeName, client.UnsafeDisableDeepCopy)
	if !ok {
		return reconcile.Result{}, nil
	}
	// If there's no associated node claim, it's not a karpenter owned node. The NodeClaim is a copy, which the
	// controller patches.
	nc, err := nodeutils.NodeClaimForNodeFrom(c.nodeClaims.Reader, ne.Object)
	if err != nil {
		// if the nodeclaim doesn't exist, or has duplicates, ignore.
		return reconcile.Result{}, nodeutils.IgnoreDuplicateNodeClaimError(nodeutils.IgnoreNodeClaimNotFoundError(fmt.Errorf("getting nodeclaims for node, %w", err)))
	}
	if !nodeclaimutils.IsManaged(nc, c.cloudProvider) {
		return reconcile.Result{}, nil
	}

	// If we've set the lastPodEvent before and it hasn't been before the timeout, don't do anything
	if !nc.Status.LastPodEventTime.Time.IsZero() && c.clock.Since(nc.Status.LastPodEventTime.Time) < dedupeTimeout {
		return reconcile.Result{}, nil
	}

	// otherwise, set the pod event time to now
	stored := nc.DeepCopy()
	nc.Status.LastPodEventTime.Time = c.clock.Now()
	if !equality.Semantic.DeepEqual(stored, nc) {
		if err = c.kubeClient.Status().Patch(ctx, nc, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}
	return reconcile.Result{}, nil
}

func (c *Controller) Name() string {
	return "nodeclaim.podevents"
}

// podEvent is what of a pod's entry is an event on its node: the Node it's bound to, and whether it's terminal or
// terminating.
//
// +state:equal
type podEvent struct {
	NodeName    string
	Terminal    bool
	Terminating bool
}

// podEvents is the pod store narrowed to podEvent: a pod appearing, binding to a node, or going terminal or terminating
// wakes it, and its other changes, such as its status, don't.
func (c *Controller) podEvents() source.SyncingSource {
	return c.pods.Source(state.SubsetOf(c.pods.Reader, func(_ types.NamespacedName, e clusterpod.Entry) podEvent {
		return podEvent{NodeName: e.Object.Spec.NodeName, Terminal: podutils.IsTerminal(e.Object), Terminating: podutils.IsTerminating(e.Object)}
	}))
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.podEvents()).
		Complete(c)
}
