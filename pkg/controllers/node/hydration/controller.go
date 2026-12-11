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

package hydration

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/klog/v2"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// Controller hydrates information to the Node which is expected in newer versions of Karpenter, but would not exist on
// pre-existing nodes. It reconciles NodeClaims, the key of the store it wakes on, and labels each one's Node.
type Controller struct {
	kubeClient    client.Writer
	cloudProvider cloudprovider.CloudProvider
	nodeClaims    *nodeclaim.Store
	nodes         clusternode.Reader
}

// NewController returns the node hydration controller, which reconciles a NodeClaim when the Node it registered links
// to it, or its NodeClass changes, as the NodeClaim store records them in the node state, and when its Node's NodeClass
// labels change, as the Node store holds them.
func NewController(kubeClient client.Writer, cloudProvider cloudprovider.CloudProvider, nodeClaims *nodeclaim.Store, nodes clusternode.Reader) *Controller {
	return &Controller{
		nodeClaims:    nodeClaims,
		nodes:         nodes,
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
	}
}

// Reconcile labels the Node of the NodeClaim the request names with the NodeClaim's NodeClass. The NodeClaim store
// holds only the cloud provider's NodeClaims.
func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	e, ok := c.nodeClaims.Get(req.Name, client.UnsafeDisableDeepCopy)
	nodeName := nodeclaim.ViewOfNodeClaim(e).NodeName()
	if !ok || nodeName == "" || e.Object.Spec.NodeClassRef == nil {
		return reconcile.Result{}, nil
	}
	nc := e.Object
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nc)))
	// The Node is the one the NodeClaim's entry links, which the controller woke on: a copy of the store's, which it
	// patches.
	ne, ok := c.nodes.Get(nodeName)
	if !ok {
		return reconcile.Result{}, nil
	}
	n := ne.Object
	stored := n.DeepCopy()
	n.Labels = lo.Assign(n.Labels, map[string]string{
		v1.NodeClassLabelKey(nc.Spec.NodeClassRef.GroupKind()): nc.Spec.NodeClassRef.Name,
	})
	if !equality.Semantic.DeepEqual(stored, n) {
		if err := c.kubeClient.Patch(ctx, n, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}
	return reconcile.Result{}, nil
}

func (c *Controller) Name() string {
	return "node.hydration"
}

// nodeClasses is the NodeClaim store narrowed to what this controller labels a Node with: the Node the NodeClaim's
// entry names and its NodeClass. It reconciles a NodeClaim once its Node links to it, such as after both at startup,
// and not on the NodeClaim's every status update.
func (c *Controller) nodeClasses() source.SyncingSource {
	return c.nodeClaims.Source(karpenterstate.SubsetOf(c.nodeClaims.Reader, func(_ string, e nodeclaim.Entry) nodeClassOf {
		return nodeClassOf{Node: nodeclaim.ViewOfNodeClaim(e).NodeName(), NodeClass: lo.FromPtr(e.Object.Spec.NodeClassRef)}
	}))
}

// nodeClassOf is what this controller reads of a NodeClaim's entry.
//
// +state:equal
type nodeClassOf struct {
	Node      string
	NodeClass v1.NodeClassReference
}

// nodeClassLabel is a Node's label of one NodeClass kind the cloud provider supports: whether it has it, and its value.
//
// +state:equal
type nodeClassLabel struct {
	Labeled bool
	Value   string
}

// nodeClassLabels is what this controller writes of a Node's entry: its labels of the NodeClass kinds the cloud
// provider supports, in their order.
//
// +state:equal
type nodeClassLabels struct {
	Labels []nodeClassLabel
}

// nodeLabels wakes the NodeClaims with a Node's providerID when the Node's NodeClass labels change, such as when
// something else removes the label the controller set, so that the reconcile sets it again. The Node's other changes,
// such as its heartbeats, don't wake them. A Node that's gone maps to none: it has no label to set.
func (c *Controller) nodeLabels() source.SyncingSource {
	keys := lo.Map(c.cloudProvider.GetSupportedNodeClasses(), func(nc status.Object, _ int) string {
		return v1.NodeClassLabelKey(object.GVK(nc).GroupKind())
	})
	return karpenterstate.Mapped(c.nodes.Source(karpenterstate.SubsetOf(c.nodes, func(_ string, e clusternode.Entry) nodeClassLabels {
		labels := nodeclaim.ViewOfNode(e).Labels()
		return nodeClassLabels{Labels: lo.Map(keys, func(key string, _ int) nodeClassLabel {
			value, labeled := labels[key]
			return nodeClassLabel{Labeled: labeled, Value: value}
		})}
	})), func(r reconcile.Request) []reconcile.Request {
		e, ok := c.nodes.Get(r.Name, client.UnsafeDisableDeepCopy)
		if !ok || e.Object == nil {
			return nil
		}
		return lo.Map(nodeclaimutils.WithProviderID(c.nodeClaims.Reader, e.Object.Spec.ProviderID, client.UnsafeDisableDeepCopy),
			func(nc *v1.NodeClaim, _ int) reconcile.Request {
				return reconcile.Request{NamespacedName: client.ObjectKeyFromObject(nc)}
			})
	})
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodeClasses()).
		WatchesRawSource(c.nodeLabels()).
		WithOptions(controller.Options{
			RateLimiter:             reasonable.RateLimiter(),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 1000, 5000),
		}).
		Complete(c)
}
