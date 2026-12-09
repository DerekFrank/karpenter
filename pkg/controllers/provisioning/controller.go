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

package provisioning

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

const (
	minReconciles = 10
	maxReconciles = 1000
)

// PodController for the resource
type PodController struct {
	kubeClient  client.Client
	provisioner *Provisioner
}

// NewPodController constructs a controller instance. It acks each provisionable pod through the provisioner's handle of
// what it decides about each pod, which the provisioner's Register claims.
func NewPodController(kubeClient client.Client, provisioner *Provisioner) *PodController {
	return &PodController{
		kubeClient:  kubeClient,
		provisioner: provisioner,
	}
}

// Reconcile the resource
func (c *PodController) Name() string {
	return "provisioner.trigger.pod"
}

func (c *PodController) Reconcile(ctx context.Context, p *corev1.Pod) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name()) //nolint:ineffassign,staticcheck

	if !pod.IsProvisionable(p) {
		return reconcile.Result{}, nil
	}
	c.provisioner.Trigger(p.UID)
	// ACK the pending pod when first observed so that total time spent pending due to Karpenter is tracked.
	c.provisioner.podScheduling.Ack(p)
	// Continue to requeue until the pod is no longer provisionable. Pods may
	// not be scheduled as expected if new pods are created while nodes are
	// coming online. Even if a provisioning loop is successful, the pod may
	// require another provisioning loop to become schedulable.
	return reconcile.Result{RequeueAfter: 10 * time.Second}, nil //statelint:poll what can make a pending pod schedulable that no store holds, such as its volumes' topology and the DaemonSets; the instance types and offerings wake the provisioner
}

func (c *PodController) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		For(&corev1.Pod{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), minReconciles, maxReconciles)}).
		Complete(reconcile.AsReconciler(m.GetClient(), c))
}

// NodeController for the resource
type NodeController struct {
	kubeClient  client.Client
	provisioner *Provisioner
	// nodes are the Nodes, whose disrupted taint wakes the controller.
	nodes *node.Store
}

// NewNodeController constructs a controller instance, which wakes on the Node store.
func NewNodeController(kubeClient client.Client, provisioner *Provisioner, nodes *node.Store) *NodeController {
	return &NodeController{
		kubeClient:  kubeClient,
		provisioner: provisioner,
		nodes:       nodes,
	}
}

// Reconcile the resource
func (c *NodeController) Name() string {
	return "provisioner.trigger.node"
}

func (c *NodeController) Reconcile(ctx context.Context, n *corev1.Node) (reconcile.Result, error) {
	//nolint:ineffassign
	ctx = injection.WithControllerName(ctx, c.Name()) //nolint:ineffassign,staticcheck

	// If the disruption taint doesn't exist and the deletion timestamp isn't set, it's not being disrupted.
	// We don't check the deletion timestamp here, as we expect the termination controller to eventually set
	// the taint when it picks up the node from being deleted.
	if !disrupted(n) {
		return reconcile.Result{}, nil
	}
	c.provisioner.Trigger(n.UID)
	// Continue to requeue until the node is no longer provisionable. Pods may
	// not be scheduled as expected if new pods are created while nodes are
	// coming online. Even if a provisioning loop is successful, the pod may
	// require another provisioning loop to become schedulable.
	return reconcile.Result{RequeueAfter: 10 * time.Second}, nil //statelint:poll what can make a disrupting node's pods schedulable that no store holds, such as their volumes' topology and the DaemonSets; the instance types and offerings wake the provisioner
}

func (c *NodeController) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		// A Node gaining or losing the disrupted taint, which is all Reconcile reads of it.
		WatchesRawSource(c.nodes.Source(state.SubsetOf(c.nodes.Reader,
			func(_ string, e node.Entry) disruptedView { return disruptedView{Disrupted: disrupted(e.Object)} }))).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), minReconciles, maxReconciles)}).
		Complete(reconcile.AsReconciler(m.GetClient(), c))
}

// disruptedView is what the NodeController reads of a Node's entry: whether the Node carries the disrupted taint.
//
// +state:equal
type disruptedView struct {
	Disrupted bool
}

// disrupted reports whether the Node carries the disrupted taint.
func disrupted(n *corev1.Node) bool {
	return lo.ContainsBy(n.Spec.Taints, func(taint corev1.Taint) bool { return taint.MatchTaint(&v1.DisruptedNoScheduleTaint) })
}
