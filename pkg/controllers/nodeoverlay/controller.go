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

package nodeoverlay

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster"
	clusternodeoverlay "sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
)

// Controller validates the NodeOverlays, surfaces their conflicts in their status, and matches the valid ones against
// every NodeClass's instance types and offerings: it publishes their adjustments to cluster state, which carries them
// onto the instance type and offering entries, and records each NodeClass whose instance types it matched them against.
type Controller struct {
	kubeClient    client.Client
	overlays      *clusternodeoverlay.Store
	nodePools     *cluster.NodePools
	nodeClasses   *nodeclass.Store
	instanceTypes *instancetype.Store
	adjustments   *clusternodeoverlay.Adjustments
	clock         clock.Clock
}

func (c *Controller) Name() string {
	return "nodeoverlay.controller"
}

// NewController constructs a controller for node overlay validation, which reads the NodeOverlays, the NodePools and
// their NodeClasses' instance types from cluster state, writes the overlays' status through kubeClient, and writes
// their adjustments through adjustments.
func NewController(clk clock.Clock, kubeClient client.Client, overlays *clusternodeoverlay.Store, nodePools *cluster.NodePools,
	nodeClasses *nodeclass.Store, instanceTypes *instancetype.Store, adjustments *clusternodeoverlay.Adjustments) *Controller {
	return &Controller{
		kubeClient:    kubeClient,
		overlays:      overlays,
		nodePools:     nodePools,
		nodeClasses:   nodeClasses,
		instanceTypes: instanceTypes,
		adjustments:   adjustments,
		clock:         clk,
	}
}

// Reconcile validates every NodeOverlay against every NodePool's instance types, and publishes the valid ones'
// adjustments.
func (c *Controller) Reconcile(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())

	overlayList := &v1alpha1.NodeOverlayList{}
	for _, e := range c.overlays.List() {
		overlayList.Items = append(overlayList.Items, *e.Object)
	}
	overlayWithRuntimeValidationFailure := map[string]error{}
	overlaysWithConflict := []string{}
	conflicts := newConflictTracker()
	nodePoolToInstanceTypes := map[string][]*cloudprovider.InstanceType{}
	nodeClassInstanceTypes := map[v1.NodeClassReference]cloudprovider.InstanceTypes{}
	// evaluated is the published generation of each NodeClass whose instance types the overlays are matched against,
	// read before its instance types, so that a republish meanwhile reads as unevaluated, and wakes the controller.
	evaluated := map[v1.NodeClassReference]int64{}

	var evaluatedNodePoolItems []v1.NodePool
	var errs error
	for name, e := range c.nodePools.List(client.UnsafeDisableDeepCopy) {
		ref := e.Object.Spec.Template.Spec.NodeClassRef
		// The NodePool's instance types without NodeOverlays: its NodeClass's.
		var its cloudprovider.InstanceTypes
		ok := ref != nil
		var published int64
		if ok {
			nc, _ := c.nodeClasses.Get(*ref, client.UnsafeDisableDeepCopy)
			published = nodeclass.ProgressOf(nc).Published
			its, ok = c.instanceTypes.NodeClass(*ref)
		}
		if !ok {
			// A NodePool whose NodeClass's instance types aren't synced, such as one whose NodeClass doesn't exist yet,
			// isn't evaluated, so that a broken NodePool doesn't block overlays from applying to the healthy ones. The
			// controller wakes once they're published.
			errs = multierr.Append(errs, fmt.Errorf("instance types for nodepool %q aren't synced", name))
			continue
		}
		nodeClassInstanceTypes[*ref] = its
		evaluated[*ref] = published
		nodePoolToInstanceTypes[name] = its
		evaluatedNodePoolItems = append(evaluatedNodePoolItems, *e.Object)
	}
	// Validate against the NodePools in a stable order.
	slices.SortFunc(evaluatedNodePoolItems, func(a, b v1.NodePool) int { return strings.Compare(a.Name, b.Name) })

	overlayList.OrderByWeight()
	var valid []v1alpha1.NodeOverlay
	for i := range overlayList.Items {
		if err := overlayList.Items[i].RuntimeValidate(ctx); err != nil {
			overlayWithRuntimeValidationFailure[overlayList.Items[i].Name] = err
			continue
		}

		if !c.validateAndUpdateInstanceTypeOverrides(conflicts, evaluatedNodePoolItems, nodePoolToInstanceTypes, overlayList.Items[i]) {
			overlaysWithConflict = append(overlaysWithConflict, overlayList.Items[i].Name)
			continue
		}
		valid = append(valid, overlayList.Items[i])
	}

	err, requeue := c.updateOverlayStatuses(ctx, overlayList.Items, overlaysWithConflict, overlayWithRuntimeValidationFailure)
	if requeue {
		return reconcile.Result{Requeue: true}, nil
	}
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("updating nodeoverlay statuses, %w", err)
	}

	capacity, price := adjustmentsOf(valid, nodeClassInstanceTypes)
	c.adjustments.Publish(capacity, price, evaluated)

	// If some NodePools' instance types aren't synced, return the aggregated errors so controller-runtime logs them via
	// its standard "Reconciler error" path and retries through the rate limiter; the controller also wakes once they
	// sync.
	if errs != nil {
		return reconcile.Result{}, errs
	}
	return reconcile.Result{}, nil
}

// adjustmentsOf matches the valid overlays, highest weight first, against each NodeClass's instance types and
// offerings. An overlay's requirements on keys an instance type defines, other than the NodePool label, match against
// the instance type; the rest, which only a NodePool's name and template labels can meet, are the adjustment's
// condition, which a NodePool's read resolves. An offering matches the overlay's requirements as it always did.
func adjustmentsOf(overlays []v1alpha1.NodeOverlay, nodeClasses map[v1.NodeClassReference]cloudprovider.InstanceTypes) (
	map[instancetype.Key]instancetype.CapacityOverlays, map[instancetype.OfferingKey]instancetype.PriceOverlays) {
	capacity := map[instancetype.Key]instancetype.CapacityOverlays{}
	price := map[instancetype.OfferingKey]instancetype.PriceOverlays{}
	for _, overlay := range overlays {
		overlayRequirements := scheduling.NewNodeSelectorRequirements(lo.Map(overlay.Spec.Requirements, func(r v1alpha1.NodeSelectorRequirement, _ int) corev1.NodeSelectorRequirement {
			return r.AsNodeSelectorRequirement()
		})...)
		overlayPrice := lo.Ternary(overlay.Spec.Price == nil, overlay.Spec.PriceAdjustment, overlay.Spec.Price)
		weight := lo.FromPtr(overlay.Spec.Weight)
		for ref, its := range nodeClasses {
			for _, it := range its {
				instanceTypeSide, condition := scheduling.NewRequirements(), scheduling.NewRequirements()
				for key, r := range overlayRequirements {
					if key != v1.NodePoolLabelKey && it.Requirements.Has(key) {
						instanceTypeSide.Add(r)
					} else {
						condition.Add(r)
					}
				}
				if !it.Requirements.IsCompatible(instanceTypeSide) {
					continue
				}
				offerings := it.Offerings.Compatible(overlayRequirements)
				if len(offerings) == 0 {
					continue
				}
				key := instancetype.Key{NodeClass: ref, Name: it.Name}
				if overlay.Spec.Capacity != nil {
					capacity[key] = append(capacity[key], instancetype.CapacityAdjustment{
						Overlay: overlay.Name, Weight: weight, Condition: condition, Capacity: overlay.Spec.Capacity,
					})
				}
				if overlayPrice == nil {
					continue
				}
				for _, o := range offerings {
					okey := instancetype.OfferingKeyOf(key, o)
					price[okey] = append(price[okey], instancetype.PriceAdjustment{
						Overlay: overlay.Name, Weight: weight, Condition: condition, Price: *overlayPrice,
					})
				}
			}
		}
	}
	return capacity, price
}

// Register wakes the controller, which validates every overlay at once, on the NodeOverlays' specs, the NodePools'
// names, template labels and NodeClasses, the NodeClasses' generations and published generations, and the instance
// types' and offerings' objects, but not on the adjustments it writes onto their entries.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.wakes()).
		WatchesRawSource(karpenterstate.Requires(c.overlays, c.nodePools, c.nodeClasses)).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: 1,
			RateLimiter:             reasonable.RateLimiter(),
		}).
		Complete(c)
}

// nodePoolInputs are what the controller matches a NodePool on.
type nodePoolInputs struct {
	Labels    map[string]string
	NodeClass *v1.NodeClassReference
}

// published is an instance type's or offering's object as the feed published it: the provider's object, by identity,
// since the feed replaces it only with one that differs, and its generation.
type published struct {
	Object     uintptr
	Generation int64
}

func (c *Controller) wakes() source.SyncingSource {
	return karpenterstate.Wake(nil,
		c.overlays.Source(karpenterstate.SemanticTileOf(c.overlays.Reader, func(_ string, e clusternodeoverlay.Entry) any { return e.Object.Generation })),
		c.nodePools.Source(karpenterstate.SemanticTileOf(c.nodePools.Reader, func(_ string, e cluster.NodePoolEntry) any {
			return nodePoolInputs{Labels: e.Object.Spec.Template.Labels, NodeClass: e.Object.Spec.Template.Spec.NodeClassRef}
		})),
		c.nodeClasses.Source(func(_ v1.NodeClassReference, e nodeclass.Entry) any {
			return [2]int64{e.Object.GetGeneration(), nodeclass.ProgressOf(e).Published}
		}),
		c.instanceTypes.Source(karpenterstate.SemanticTileOf(c.instanceTypes.Reader, func(_ instancetype.Key, e instancetype.Entry) any {
			return published{Object: reflect.ValueOf(e.Object.InstanceType).Pointer(), Generation: e.Object.Generation}
		})),
		c.instanceTypes.Offerings.Source(karpenterstate.SemanticTileOf(c.instanceTypes.Offerings, func(_ instancetype.OfferingKey, e instancetype.OfferingEntry) any {
			return published{Object: reflect.ValueOf(e.Object.Offering).Pointer(), Generation: e.Object.Generation}
		})),
	)
}

func (c *Controller) validateAndUpdateInstanceTypeOverrides(conflicts *conflictTracker, nodePoolList []v1.NodePool, nodePoolToInstanceTypes map[string][]*cloudprovider.InstanceType, overlay v1alpha1.NodeOverlay) bool {
	// An overlay is validated against each NodePool's instance types, which are its NodeClass's, with the NodePool's
	// name and template labels as requirements: an overlay that selects on them conflicts only where both select the
	// same NodePool.
	for i := range nodePoolList {
		if !c.validateInstanceTypesOverride(conflicts, nodePoolList[i], nodePoolToInstanceTypes[nodePoolList[i].Name], overlay) {
			return false
		}
	}

	// We separate the validation and storage steps to prevent partial application of invalid node overlays.
	// This two-step process verifies that all instance types across all NodePools are valid before
	// applying any updates, ensuring atomicity of the operation.
	for i := range nodePoolList {
		c.storeUpdatesForInstanceTypeOverride(conflicts, nodePoolList[i], nodePoolToInstanceTypes[nodePoolList[i].Name], overlay)
	}

	return true
}

func (c *Controller) validateInstanceTypesOverride(store *conflictTracker, nodePool v1.NodePool, its []*cloudprovider.InstanceType, overlay v1alpha1.NodeOverlay) bool {
	overlayRequirements := scheduling.NewNodeSelectorRequirements(lo.Map(overlay.Spec.Requirements, func(r v1alpha1.NodeSelectorRequirement, _ int) corev1.NodeSelectorRequirement {
		return r.AsNodeSelectorRequirement()
	})...)

	for _, it := range its {
		offerings := getOverlaidOfferings(nodePool, it, overlayRequirements)
		// if we are not able to find any offerings for an instance type
		// This will mean that the overlay does not select on the instance all together
		if len(offerings) == 0 {
			continue
		}

		conflictingPriceOverlay := c.isPriceUpdatesConflicting(store, nodePool.Name, it.Name, offerings, overlay)
		conflictingCapacityOverlay := c.isCapacityUpdatesConflicting(store, nodePool.Name, it.Name, overlay)
		// When we find an instance type that is matches a set offering, we will track that based on the
		// overlay that is applied
		if conflictingPriceOverlay || conflictingCapacityOverlay {
			return false
		}
	}

	return true
}

func (c *Controller) storeUpdatesForInstanceTypeOverride(store *conflictTracker, nodePool v1.NodePool, its []*cloudprovider.InstanceType, overlay v1alpha1.NodeOverlay) {
	overlayRequirements := scheduling.NewNodeSelectorRequirements(lo.Map(overlay.Spec.Requirements, func(r v1alpha1.NodeSelectorRequirement, _ int) corev1.NodeSelectorRequirement {
		return r.AsNodeSelectorRequirement()
	})...)

	for _, it := range its {
		offerings := getOverlaidOfferings(nodePool, it, overlayRequirements)
		// if we are not able to find any offerings for an instance type
		// This will mean that the overlay does not select on the instance all together
		if len(offerings) == 0 {
			continue
		}

		store.updateInstanceTypeOffering(nodePool.Name, it.Name, overlay, offerings)
		store.updateInstanceTypeCapacity(nodePool.Name, it.Name, overlay)
	}
}

// getOverlaidOfferings will validate that an instance type matches a set of node overlay requirements
// if true, the set of Compatible offering. This function effectively assumes, that if the if there are no offering returned then
// the instance type is not Compatible with the overlay requirements. In cases, were an capacity overlay is being intended to be applied
// based on the offerings, this will be an all or nothing operation. If one offering matches to the requirements
// it will be applied at the instance type level or all the offerings.
func getOverlaidOfferings(nodePool v1.NodePool, it *cloudprovider.InstanceType, overlayReq scheduling.Requirements) cloudprovider.Offerings {
	// The additional requirements will be added to the instance type during scheduling simulation
	// Since getting instance types is done on a NodePool level, these requirements were always assumed
	// to be allowed with these instance types.
	instanceTypeRequirements := scheduling.NewRequirements(
		scheduling.NewRequirement(v1.NodePoolLabelKey, corev1.NodeSelectorOpIn, nodePool.Name),
	)
	instanceTypeRequirements.Add(scheduling.NewLabelRequirements(nodePool.Spec.Template.ObjectMeta.Labels).Values()...)
	instanceTypeRequirements.Add(it.Requirements.Values()...)

	if !instanceTypeRequirements.IsCompatible(overlayReq) {
		return nil
	}
	return it.Offerings.Compatible(overlayReq)
}

func (c *Controller) isPriceUpdatesConflicting(store *conflictTracker, nodePoolName string, instanceTypeName string, offerings cloudprovider.Offerings, overlay v1alpha1.NodeOverlay) bool {
	if overlay.Spec.Price == nil && overlay.Spec.PriceAdjustment == nil {
		return false
	}

	for _, of := range offerings {
		if foundConflict := store.isOfferingUpdateConflicting(nodePoolName, instanceTypeName, of, overlay); foundConflict {
			return true
		}
	}
	return false
}

func (c *Controller) isCapacityUpdatesConflicting(store *conflictTracker, nodePoolName string, instanceTypeName string, overlay v1alpha1.NodeOverlay) bool {
	if overlay.Spec.Capacity == nil {
		return false
	}

	if foundConflict := store.isCapacityUpdateConflicting(nodePoolName, instanceTypeName, overlay); foundConflict {
		return true
	}
	return false
}

func (c *Controller) updateOverlayStatuses(ctx context.Context, overlayList []v1alpha1.NodeOverlay, overlaysWithConflict []string, overlayWithRuntimeValidationFailure map[string]error) (error, bool) {
	errs := make([]error, 0, len(overlayList))
	for i := range overlayList {
		stored := overlayList[i].DeepCopy()
		overlayList[i].StatusConditions(status.WithClock(c.clock)).SetTrue(v1alpha1.ConditionTypeValidationSucceeded)
		if err, ok := overlayWithRuntimeValidationFailure[overlayList[i].Name]; ok {
			overlayList[i].StatusConditions(status.WithClock(c.clock)).SetFalse(v1alpha1.ConditionTypeValidationSucceeded, "RuntimeValidation", err.Error())
		} else if lo.Contains(overlaysWithConflict, overlayList[i].Name) {
			overlayList[i].StatusConditions(status.WithClock(c.clock)).SetFalse(v1alpha1.ConditionTypeValidationSucceeded, "Conflict", "conflict with another overlay")
		}

		if !equality.Semantic.DeepEqual(stored, overlayList[i]) {
			// We use client.MergeFromWithOptimisticLock because patching a list with a JSON merge patch
			// can cause races due to the fact that it fully replaces the list on a change
			// Here, we are updating the status condition list
			if err := c.kubeClient.Status().Patch(ctx, &overlayList[i], client.MergeFromWithOptions(stored, client.MergeFromWithOptimisticLock{})); err != nil {
				// Recompute validation in two scenarios:
				// 1. When encountering a conflict error - this may indicate changes were made to a node overlay
				// 2. When an expected overlay is missing from the cluster - this may indicate a previously
				//    identified validation error might have been resolved
				if errors.IsConflict(err) || errors.IsNotFound(err) {
					return nil, true
				}
				errs = append(errs, err)
			}
		}
	}
	return multierr.Combine(errs...), false
}
