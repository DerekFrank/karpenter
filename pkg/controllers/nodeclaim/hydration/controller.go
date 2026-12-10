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

	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/klog/v2"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/controller-runtime/pkg/controller"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// Controller hydrates information to the NodeClaim which is expected in newer versions of Karpenter, but would not
// exist on pre-existing NodeClaims.
type Controller struct {
	kubeClient    client.Writer
	cloudProvider cloudprovider.CloudProvider
	nodeClaims    *clusternodeclaim.Store
}

// NewController returns the NodeClaim hydration controller, which reads the NodeClaims it labels from nodeClaims.
func NewController(kubeClient client.Writer, cloudProvider cloudprovider.CloudProvider, nodeClaims *clusternodeclaim.Store) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodeClaims:    nodeClaims,
	}
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodeClaim is a copy of the store's, which the controller patches.
	e, ok := c.nodeClaims.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	nc := e.Object
	if nc.Status.NodeName != "" {
		ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("Node", klog.KRef("", nc.Status.NodeName)))
	}

	if !nodeclaimutils.IsManaged(nc, c.cloudProvider) {
		return reconcile.Result{}, nil
	}

	stored := nc.DeepCopy()
	nc.Labels = lo.Assign(nc.Labels, map[string]string{
		v1.NodeClassLabelKey(nc.Spec.NodeClassRef.GroupKind()): nc.Spec.NodeClassRef.Name,
	})
	if !equality.Semantic.DeepEqual(stored, nc) {
		if err := c.kubeClient.Patch(ctx, nc, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}
	return reconcile.Result{}, nil
}

func (c *Controller) Name() string {
	return "nodeclaim.hydration"
}

// nodeClassOf is what the controller reads of a NodeClaim's entry: its NodeClass, and the NodeClass label it carries.
//
// +state:equal
type nodeClassOf struct {
	NodeClass v1.NodeClassReference
	Label     string
	Labeled   bool
}

// nodeClasses is the NodeClaim store narrowed to nodeClassOf: a NodeClaim appearing, its NodeClass changing, or its
// NodeClass label changing wakes it, and its status doesn't.
func (c *Controller) nodeClasses() source.SyncingSource {
	return c.nodeClaims.Source(state.SubsetOf(c.nodeClaims.Reader, func(_ string, e clusternodeclaim.Entry) nodeClassOf {
		ref := lo.FromPtr(e.Object.Spec.NodeClassRef)
		// The NodeClaim's own label, which the controller sets, not its node's.
		label, labeled := e.Object.GetLabels()[v1.NodeClassLabelKey(ref.GroupKind())]
		return nodeClassOf{NodeClass: ref, Label: label, Labeled: labeled}
	}))
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.nodeClasses()).
		WithOptions(controller.Options{
			RateLimiter:             reasonable.RateLimiter(),
			MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 1000, 5000),
		}).
		Complete(c)
}
