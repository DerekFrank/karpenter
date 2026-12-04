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

package fake

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

func init() {
	v1.WellKnownLabels = v1.WellKnownLabels.Insert(v1alpha1.LabelReservationID)
	cloudprovider.ReservationIDLabel = v1alpha1.LabelReservationID
	cloudprovider.ReservedCapacityLabels.Insert(v1alpha1.LabelReservationID)
}

var _ cloudprovider.CloudProvider = (*CloudProvider)(nil)

type CloudProvider struct {
	// InstanceTypeList are the instance types of every NodeClass, unless InstanceTypesForNodeClass sets a NodeClass's,
	// or DefaultInstanceTypes while it's nil.
	InstanceTypeList []*cloudprovider.InstanceType
	// InstanceTypesForNodeClass and ErrorsForNodeClass are what InstanceTypes returns for a NodeClass, by name. A suite
	// that gives a NodePool instance types of its own gives it a NodeClass of its own.
	InstanceTypesForNodeClass map[string][]*cloudprovider.InstanceType
	ErrorsForNodeClass        map[string]error
	// ObservedGenerations are the NodeClass generations InstanceTypes reports, by NodeClass name, for a provider that
	// hasn't observed a NodeClass's spec yet. A NodeClass without one reports its own generation.
	ObservedGenerations map[string]int64
	changes             *instanceTypeChanges

	mu sync.RWMutex
	// CreateCalls contains the arguments for every create call that was made since it was cleared
	CreateCalls        []*v1.NodeClaim
	AllowedCreateCalls int
	NextCreateErr      error
	NextGetErr         error
	NextDeleteErr      error
	NextRebootErr      error
	DeleteCalls        []*v1.NodeClaim
	RebootCalls        []*v1.NodeClaim
	RebootOperationIDs []string
	GetCalls           []string

	CreatedNodeClaims         map[string]*v1.NodeClaim
	Drifted                   cloudprovider.DriftReason
	NodeClassGroupVersionKind []schema.GroupVersionKind
	RepairPolicy              []cloudprovider.RepairPolicy
}

func NewCloudProvider() *CloudProvider {
	return &CloudProvider{
		AllowedCreateCalls:        math.MaxInt,
		CreatedNodeClaims:         map[string]*v1.NodeClaim{},
		InstanceTypesForNodeClass: map[string][]*cloudprovider.InstanceType{},
		ErrorsForNodeClass:        map[string]error{},
		ObservedGenerations:       map[string]int64{},
		changes:                   &instanceTypeChanges{},
	}
}

// Reset is for BeforeEach calls in testing to reset the tracking of CreateCalls
func (c *CloudProvider) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.CreateCalls = nil
	c.CreatedNodeClaims = map[string]*v1.NodeClaim{}
	c.InstanceTypeList = nil
	c.InstanceTypesForNodeClass = map[string][]*cloudprovider.InstanceType{}
	c.ErrorsForNodeClass = map[string]error{}
	c.ObservedGenerations = map[string]int64{}
	c.AllowedCreateCalls = math.MaxInt
	c.NextCreateErr = nil
	c.NextDeleteErr = nil
	c.NextRebootErr = nil
	c.NextGetErr = nil
	c.DeleteCalls = []*v1.NodeClaim{}
	c.RebootCalls = nil
	c.RebootOperationIDs = nil
	c.GetCalls = nil
	c.Drifted = ""
	c.NodeClassGroupVersionKind = []schema.GroupVersionKind{
		{
			Group:   "",
			Version: "",
			Kind:    "",
		},
	}
	c.RepairPolicy = []cloudprovider.RepairPolicy{
		{
			ConditionType:          "BadNode",
			ConditionStatus:        corev1.ConditionFalse,
			TolerationDuration:     30 * time.Minute,
			TerminationGracePeriod: lo.ToPtr(time.Duration(0)),
			Action:                 cloudprovider.ReplaceNode,
		},
	}
}

func (c *CloudProvider) Reboot(_ context.Context, nodeClaim *v1.NodeClaim, operationID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.NextRebootErr != nil {
		temp := c.NextRebootErr
		c.NextRebootErr = nil
		return temp
	}
	c.RebootCalls = append(c.RebootCalls, nodeClaim)
	c.RebootOperationIDs = append(c.RebootOperationIDs, operationID)
	return nil
}

func (c *CloudProvider) Create(ctx context.Context, nodeClaim *v1.NodeClaim) (*v1.NodeClaim, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.NextCreateErr != nil {
		temp := c.NextCreateErr
		c.NextCreateErr = nil
		return nil, temp
	}

	c.CreateCalls = append(c.CreateCalls, nodeClaim)
	if len(c.CreateCalls) > c.AllowedCreateCalls {
		return &v1.NodeClaim{}, fmt.Errorf("erroring as number of AllowedCreateCalls has been exceeded")
	}
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	// A NodeClaim launches from its NodeClass's instance types.
	instanceTypes := lo.Filter(c.instanceTypesOf(lo.FromPtr(nodeClaim.Spec.NodeClassRef).Name), func(i *cloudprovider.InstanceType, _ int) bool {
		if !reqs.IsCompatible(i.Requirements, scheduling.AllowUndefinedWellKnownLabels) {
			return false
		}
		return len(fittingOfferings(i, reqs, nodeClaim.Spec.Resources.Requests)) != 0
	})
	// Order instance types so that we get the cheapest instance types of the available offerings
	sort.Slice(instanceTypes, func(i, j int) bool {
		iOfferings := fittingOfferings(instanceTypes[i], reqs, nodeClaim.Spec.Resources.Requests)
		jOfferings := fittingOfferings(instanceTypes[j], reqs, nodeClaim.Spec.Resources.Requests)
		return iOfferings.Cheapest().Price < jOfferings.Cheapest().Price
	})
	instanceType := instanceTypes[0]
	// Labels
	labels := map[string]string{}
	for key, requirement := range instanceType.Requirements {
		if requirement.Operator() == corev1.NodeSelectorOpIn {
			labels[key] = requirement.Values()[0]
		}
	}
	// Find offering, prioritizing reserved instances
	var offering *cloudprovider.Offering
	offerings := fittingOfferings(instanceType, reqs, nodeClaim.Spec.Resources.Requests)
	lo.Must0(len(offerings) != 0, "created nodeclaim with no available offerings")
	for _, o := range offerings {
		// Only launch into a reserved offering that still has capacity. A full reservation stays Available (health) but
		// is not launchable — matching the real provider, where reservation capacity and offering availability are
		// independent axes (a full-but-healthy reservation is Available=true with ReservationCapacity=0). We do NOT
		// flip Available on exhaustion; downstream scheduling/pricing already treats a zero-capacity reserved offering
		// as non-launchable (see Offering.Launchable / offeringsToReserve).
		if o.CapacityType() == v1.CapacityTypeReserved && o.ReservationCapacity > 0 {
			o.ReservationCapacity -= 1
			offering = o
			break
		}
	}
	if offering == nil {
		offering = offerings[0]
	}
	// Propagate labels dictated by offering requirements - e.g. zone, capacity-type, and reservation-id
	for _, req := range offering.Requirements {
		labels[req.Key] = req.Any()
	}

	created := &v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        nodeClaim.Name,
			Labels:      lo.Assign(labels, nodeClaim.Labels),
			Annotations: nodeClaim.Annotations,
		},
		Spec: *nodeClaim.Spec.DeepCopy(),
		Status: v1.NodeClaimStatus{
			ProviderID:  test.RandomProviderID(),
			Capacity:    lo.PickBy(instanceType.Capacity, func(_ corev1.ResourceName, v resource.Quantity) bool { return !resources.IsZero(v) }),
			Allocatable: lo.PickBy(instanceType.Allocatable(), func(_ corev1.ResourceName, v resource.Quantity) bool { return !resources.IsZero(v) }),
		},
	}
	c.CreatedNodeClaims[created.Status.ProviderID] = created
	return created, nil
}

// fittingOfferings returns the instance type's available offerings that are compatible with the requirements and
// belong to an allocatable group the requests fit in. Offerings with a CapacityOverride or OverheadOverride form their
// own groups, so the offering a NodeClaim launches into must be chosen by its group's allocatable, not the base one.
func fittingOfferings(instanceType *cloudprovider.InstanceType, reqs scheduling.Requirements, requests corev1.ResourceList) cloudprovider.Offerings {
	var offerings cloudprovider.Offerings
	for _, group := range instanceType.AllocatableOfferingsList() {
		if !resources.Fits(requests, group.Allocatable) {
			continue
		}
		offerings = append(offerings, group.Offerings.Compatible(reqs)...)
	}
	return offerings
}

func (c *CloudProvider) Get(_ context.Context, id string) (*v1.NodeClaim, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.NextGetErr != nil {
		tempError := c.NextGetErr
		c.NextGetErr = nil
		return nil, tempError
	}
	c.GetCalls = append(c.GetCalls, id)
	if nodeClaim, ok := c.CreatedNodeClaims[id]; ok {
		return nodeClaim.DeepCopy(), nil
	}
	return nil, cloudprovider.NewNodeClaimNotFoundError(serrors.Wrap(fmt.Errorf("no nodeclaim exists with id"), "id", id))
}

func (c *CloudProvider) List(_ context.Context) ([]*v1.NodeClaim, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return lo.Map(lo.Values(c.CreatedNodeClaims), func(nc *v1.NodeClaim, _ int) *v1.NodeClaim {
		return nc.DeepCopy()
	}), nil
}

// InstanceTypes returns the NodeClass's instance types: those InstanceTypesForNodeClass sets for it by name, or else
// InstanceTypeList, or else DefaultInstanceTypes. It reads only the NodeClass it's passed, as a provider does.
func (c *CloudProvider) InstanceTypes(_ context.Context, nodeClass client.Object) (cloudprovider.InstanceTypeSet, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	name := nodeClass.GetName()
	if err, ok := c.ErrorsForNodeClass[name]; ok {
		return cloudprovider.InstanceTypeSet{}, err
	}
	generation := nodeClass.GetGeneration()
	if g, ok := c.ObservedGenerations[name]; ok {
		generation = g
	}
	return cloudprovider.InstanceTypeSet{Items: c.instanceTypesOf(name), ObservedGeneration: generation}, nil
}

// GetInstanceTypes returns the instance types of every NodeClass the suite sets none for: InstanceTypeList, or else
// DefaultInstanceTypes.
func (c *CloudProvider) GetInstanceTypes(context.Context, *v1.NodePool) ([]*cloudprovider.InstanceType, error) {
	return c.instanceTypesOf(""), nil
}

func (c *CloudProvider) instanceTypesOf(nodeClass string) []*cloudprovider.InstanceType {
	if its, ok := c.InstanceTypesForNodeClass[nodeClass]; ok {
		return its
	}
	if c.InstanceTypeList != nil {
		return c.InstanceTypeList
	}
	return DefaultInstanceTypes()
}

// InstanceTypeChanges emits the NodeClasses a suite names with EmitInstanceTypeChange, as a provider emits the
// NodeClasses whose instance types change out of band.
func (c *CloudProvider) InstanceTypeChanges() source.TypedSource[reconcile.Request] {
	return source.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		c.changes.add(queue)
		return nil
	})
}

// EmitInstanceTypeChange emits the NodeClass named name on InstanceTypeChanges, or every NodeClass for "".
func (c *CloudProvider) EmitInstanceTypeChange(name string) {
	c.changes.emit(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// instanceTypeChanges are the queues InstanceTypeChanges started on.
type instanceTypeChanges struct {
	mu     sync.Mutex
	queues []workqueue.TypedRateLimitingInterface[reconcile.Request]
}

func (i *instanceTypeChanges) add(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.queues = append(i.queues, q)
}

func (i *instanceTypeChanges) emit(r reconcile.Request) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, q := range i.queues {
		q.Add(r)
	}
}

// DefaultInstanceTypes are the instance types the fake reports when a suite sets none: new ones on each call.
func DefaultInstanceTypes() []*cloudprovider.InstanceType {
	return []*cloudprovider.InstanceType{
		NewInstanceType("default-instance-type"),
		NewInstanceType("small-instance-type",
			WithResources(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			}),
		),
		NewInstanceType("gpu-vendor-instance-type",
			WithResources(corev1.ResourceList{
				ResourceGPUVendorA: resource.MustParse("2"),
			}),
		),
		NewInstanceType("gpu-vendor-b-instance-type",
			WithResources(corev1.ResourceList{
				ResourceGPUVendorB: resource.MustParse("2"),
			}),
		),
		NewInstanceType("arm-instance-type",
			WithArchitecture("arm64"),
			WithOperatingSystems("ios", string(corev1.Linux), string(corev1.Windows), "darwin"),
			WithResources(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
			}),
		),
		NewInstanceType("single-pod-instance-type",
			WithResources(corev1.ResourceList{
				corev1.ResourcePods: resource.MustParse("1"),
			}),
		),
	}
}

func (c *CloudProvider) Delete(_ context.Context, nc *v1.NodeClaim) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.NextDeleteErr != nil {
		tempError := c.NextDeleteErr
		c.NextDeleteErr = nil
		return tempError
	}

	c.DeleteCalls = append(c.DeleteCalls, nc)
	if _, ok := c.CreatedNodeClaims[nc.Status.ProviderID]; ok {
		delete(c.CreatedNodeClaims, nc.Status.ProviderID)
		return nil
	}
	return cloudprovider.NewNodeClaimNotFoundError(serrors.Wrap(fmt.Errorf("no nodeclaim exists with provider id"), "provider-id", nc.Status.ProviderID))
}

func (c *CloudProvider) IsDrifted(context.Context, *v1.NodeClaim) (cloudprovider.DriftReason, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.Drifted, nil
}

func (c *CloudProvider) RepairPolicies() []cloudprovider.RepairPolicy {
	return c.RepairPolicy
}

// Name returns the CloudProvider implementation name.
func (c *CloudProvider) Name() string {
	return "fake"
}

func (c *CloudProvider) GetSupportedNodeClasses() []status.Object {
	return []status.Object{&v1alpha1.TestNodeClass{}}
}
