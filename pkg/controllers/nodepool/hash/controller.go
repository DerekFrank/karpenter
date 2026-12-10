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

package hash

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"

	"github.com/awslabs/operatorpkg/state"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	"k8s.io/apimachinery/pkg/api/equality"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
)

// Controller is hash controller that constructs a hash based on the fields that are considered for static drift.
// The hash is placed in the metadata for increased observability and should be found on each object.
type Controller struct {
	kubeClient    client.Writer
	cloudProvider cloudprovider.CloudProvider
	// nodePools are the NodePools it hashes, and nodeClaims their NodeClaims, by their NodePool label.
	nodePools  *clusternodepool.Store
	nodeClaims clusternodeclaim.Reader
}

// NewController returns the NodePool hash controller, which reads the NodePools it hashes from nodePools, and the
// NodeClaims whose hash version it updates from nodeClaims.
func NewController(kubeClient client.Writer, cloudProvider cloudprovider.CloudProvider, nodePools *clusternodepool.Store,
	nodeClaims clusternodeclaim.Reader) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		cloudProvider: cloudProvider,
		nodePools:     nodePools,
		nodeClaims:    nodeClaims,
	}
}

// Reconcile the resource
func (c *Controller) Name() string {
	return "nodepool.hash"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	// The NodePool is a copy of the store's, which the controller patches.
	e, ok := c.nodePools.Get(req.Name)
	if !ok {
		return reconcile.Result{}, nil
	}
	np := e.Object
	if !nodepoolutils.IsManaged(np, c.cloudProvider) {
		return reconcile.Result{}, nil
	}

	stored := np.DeepCopy()

	if np.Annotations[v1.NodePoolHashVersionAnnotationKey] != v1.NodePoolHashVersion {
		if err := c.updateNodeClaimHash(ctx, np); err != nil {
			return reconcile.Result{}, err
		}
	}
	np.Annotations = lo.Assign(np.Annotations, map[string]string{
		v1.NodePoolHashAnnotationKey:        np.Hash(),
		v1.NodePoolHashVersionAnnotationKey: v1.NodePoolHashVersion,
	})

	if !equality.Semantic.DeepEqual(stored, np) {
		if err := c.kubeClient.Patch(ctx, np, client.MergeFrom(stored)); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
	}
	return reconcile.Result{}, nil
}

// hashed is what the controller reads of a NodePool's entry: whether it's managed, its spec, through its generation,
// and the hash annotations it sets.
//
// +state:equal
type hashed struct {
	Managed     bool
	Generation  int64
	Hash        string
	HashVersion string
}

// hashes is the NodePool store narrowed to hashed, so that the NodePool's status updates don't wake it.
func (c *Controller) hashes() source.SyncingSource {
	return c.nodePools.Source(state.SubsetOf(c.nodePools.Reader, func(_ string, e clusternodepool.Entry) hashed {
		return hashed{
			Managed:     nodepoolutils.IsManaged(e.Object, c.cloudProvider),
			Generation:  e.Object.Generation,
			Hash:        e.Object.Annotations[v1.NodePoolHashAnnotationKey],
			HashVersion: e.Object.Annotations[v1.NodePoolHashVersionAnnotationKey],
		}
	}))
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.hashes()).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), 10, 1000)}).
		Complete(c)
}

// Updating `nodepool-hash-version` annotation inside the karpenter controller means a breaking change has been made to the hash calculation.
// The `nodepool-hash` annotation on the NodePool will be updated, due to the breaking change, making the `nodepool-hash` on the NodeClaim different from
// NodePool. Since, we cannot rely on the `nodepool-hash` on the NodeClaims, due to the breaking change, we will need to re-calculate the hash and update the annotation.
// For more information on the Drift Hash Versioning: https://github.com/kubernetes-sigs/karpenter/blob/main/designs/drift-hash-versioning.md
func (c *Controller) updateNodeClaimHash(ctx context.Context, np *v1.NodePool) error {
	// The NodeClaims are copies of the store's, which the controller patches. An entry that changed since the index
	// read its keys may have left the NodePool.
	var nodeClaims []*v1.NodeClaim
	for _, e := range clusternodeclaim.ByNodePool.List(c.nodeClaims, np.Name) {
		if e.Object.GetLabels()[v1.NodePoolLabelKey] == np.Name {
			nodeClaims = append(nodeClaims, e.Object)
		}
	}

	errs := make([]error, len(nodeClaims))
	for i, nc := range nodeClaims {
		stored := nc.DeepCopy()

		if nc.Annotations[v1.NodePoolHashVersionAnnotationKey] != v1.NodePoolHashVersion {
			nc.Annotations = lo.Assign(nc.Annotations, map[string]string{
				v1.NodePoolHashVersionAnnotationKey: v1.NodePoolHashVersion,
			})

			// Any NodeClaim that is already drifted will remain drifted if the karpenter.sh/nodepool-hash-version doesn't match
			// Since the hashing mechanism has changed we will not be able to determine if the drifted status of the NodeClaim has changed
			if nc.StatusConditions().Get(v1.ConditionTypeDrifted) == nil {
				nc.Annotations = lo.Assign(nc.Annotations, map[string]string{
					v1.NodePoolHashAnnotationKey: np.Hash(),
				})
			}

			if !equality.Semantic.DeepEqual(stored, nc) {
				if err := c.kubeClient.Patch(ctx, nc, client.MergeFrom(stored)); err != nil {
					errs[i] = client.IgnoreNotFound(err)
				}
			}
		}
	}

	return multierr.Combine(errs...)
}
