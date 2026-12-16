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
	"slices"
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
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/offering"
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
	// itMu guards the instance types the offering source resolves, which only the setters and Create change, each
	// refreshing the source before it returns.
	itMu sync.RWMutex
	// instanceTypeList are the instance types of every NodeClass, unless instanceTypesForNodeClass sets a NodeClass's:
	// one set of DefaultInstanceTypes until SetInstanceTypes sets others.
	instanceTypeList []*cloudprovider.InstanceType
	// instanceTypesForNodeClass and errorsForNodeClass are what the source resolves for a NodeClass, by name. A suite
	// that gives a NodePool instance types of its own gives it a NodeClass of its own.
	instanceTypesForNodeClass map[string][]*cloudprovider.InstanceType
	errorsForNodeClass        map[string]error
	// observedGenerations are the NodeClass generations the provider has observed, by NodeClass name, for a provider
	// that hasn't observed a NodeClass's spec yet: the source resolves a NodeClass as reflecting this generation.
	observedGenerations map[string]int64
	// held are the NodeClasses whose resolution blocks until its channel closes, by name.
	held map[string]chan struct{}
	// insufficient are the offerings a Create finds without capacity (SetInsufficientCapacity), and unavailable those
	// it found so, which the source resolves as unavailable, as a provider's capacity error cache does.
	insufficient map[offeringID]struct{}
	unavailable  map[offeringID]struct{}
	// consumed counts the launches into each reserved offering, by the provider's own offering, which the source
	// resolves as that much less ReservationCapacity.
	consumed map[*cloudprovider.Offering]int
	// offerings is the provider's offering source, which resolves each NodeClass's instance types (resolve), built on
	// first use, so that a zero CloudProvider has one too.
	offerings     *offering.Source
	offeringsOnce sync.Once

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
	c := &CloudProvider{
		AllowedCreateCalls:        math.MaxInt,
		CreatedNodeClaims:         map[string]*v1.NodeClaim{},
		instanceTypeList:          DefaultInstanceTypes(),
		instanceTypesForNodeClass: map[string][]*cloudprovider.InstanceType{},
		errorsForNodeClass:        map[string]error{},
		observedGenerations:       map[string]int64{},
		insufficient:              map[offeringID]struct{}{},
		unavailable:               map[offeringID]struct{}{},
		consumed:                  map[*cloudprovider.Offering]int{},
	}
	return c
}

// offeringID names an offering across NodeClasses: its instance type's name, zone and capacity type.
type offeringID struct {
	instanceType, zone, capacityType string
}

func offeringIDOf(it *cloudprovider.InstanceType, o *cloudprovider.Offering) offeringID {
	return offeringID{instanceType: it.Name, zone: o.Zone(), capacityType: o.CapacityType()}
}

// Reset is for BeforeEach calls in testing to reset the tracking of CreateCalls. It resets the instance types to one
// new set of DefaultInstanceTypes, with no errors, observed generations, capacity errors or consumed reservations, and
// resolves every NodeClass the offering source observed again, as a provider whose state changed does, so that a
// cluster state that follows it holds the reset instance types as Reset returns. A NodeClass a spec deletes is dropped
// once the NodeClass controller observes it gone.
func (c *CloudProvider) Reset() {
	c.itMu.Lock()
	c.instanceTypeList = DefaultInstanceTypes()
	c.instanceTypesForNodeClass = map[string][]*cloudprovider.InstanceType{}
	c.errorsForNodeClass = map[string]error{}
	c.observedGenerations = map[string]int64{}
	c.insufficient = map[offeringID]struct{}{}
	c.unavailable = map[offeringID]struct{}{}
	c.consumed = map[*cloudprovider.Offering]int{}
	for _, release := range c.held {
		close(release)
	}
	c.held = nil
	c.itMu.Unlock()
	c.refresh(context.Background(), "")
	c.mu.Lock()
	defer c.mu.Unlock()
	c.CreateCalls = nil
	c.CreatedNodeClaims = map[string]*v1.NodeClaim{}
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

// Create launches the NodeClaim into the cheapest offering of its NodeClass's instance types that fits it, a reserved
// one with capacity first, skipping the offerings it found without capacity. One SetInsufficientCapacity names fails
// with an InsufficientCapacityError and is unavailable from then on; one of a reservation is launched into once per
// unit of its ReservationCapacity. Either change is resolved into the offering source before Create returns, as a
// provider writes through what it causes.
func (c *CloudProvider) Create(ctx context.Context, nodeClaim *v1.NodeClaim) (*v1.NodeClaim, error) {
	created, changed, err := c.create(nodeClaim)
	if changed {
		c.refresh(ctx, "")
	}
	return created, err
}

// create launches the NodeClaim, and returns whether it changed what the offering source resolves.
func (c *CloudProvider) create(nodeClaim *v1.NodeClaim) (*v1.NodeClaim, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.NextCreateErr != nil {
		temp := c.NextCreateErr
		c.NextCreateErr = nil
		return nil, false, temp
	}

	c.CreateCalls = append(c.CreateCalls, nodeClaim)
	if len(c.CreateCalls) > c.AllowedCreateCalls {
		return &v1.NodeClaim{}, false, fmt.Errorf("erroring as number of AllowedCreateCalls has been exceeded")
	}
	c.itMu.Lock()
	defer c.itMu.Unlock()
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	// fitting are the offerings of an instance type the NodeClaim can launch into: those that fit it, but for the ones
	// Create found without capacity.
	fitting := func(it *cloudprovider.InstanceType) cloudprovider.Offerings {
		return lo.Reject(fittingOfferings(it, reqs, nodeClaim.Spec.Resources.Requests), func(o *cloudprovider.Offering, _ int) bool {
			_, ok := c.unavailable[offeringIDOf(it, o)]
			return ok
		})
	}
	// A NodeClaim launches from its NodeClass's instance types.
	instanceTypes := lo.Filter(slices.Clone(c.instanceTypesOf(lo.FromPtr(nodeClaim.Spec.NodeClassRef).Name)), func(i *cloudprovider.InstanceType, _ int) bool {
		if !reqs.IsCompatible(i.Requirements, scheduling.AllowUndefinedWellKnownLabels) {
			return false
		}
		return len(fitting(i)) != 0
	})
	if len(instanceTypes) == 0 && len(c.unavailable) > 0 {
		return nil, false, cloudprovider.NewInsufficientCapacityError(fmt.Errorf("every offering that fits the nodeclaim is without capacity"))
	}
	// Order instance types so that we get the cheapest instance types of the available offerings
	sort.Slice(instanceTypes, func(i, j int) bool {
		return fitting(instanceTypes[i]).Cheapest().Price < fitting(instanceTypes[j]).Cheapest().Price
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
	offerings := fitting(instanceType)
	lo.Must0(len(offerings) != 0, "created nodeclaim with no available offerings")
	changed := false
	for _, o := range offerings {
		// Only launch into a reserved offering that still has capacity. A full reservation stays Available (health) but
		// is not launchable — matching the real provider, where reservation capacity and offering availability are
		// independent axes (a full-but-healthy reservation is Available=true with ReservationCapacity=0). We do NOT
		// flip Available on exhaustion; downstream scheduling/pricing already treats a zero-capacity reserved offering
		// as non-launchable (see Offering.Launchable / offeringsToReserve).
		if o.CapacityType() == v1.CapacityTypeReserved && o.ReservationCapacity-c.consumed[o] > 0 {
			c.consumed = lo.Assign(c.consumed, map[*cloudprovider.Offering]int{o: c.consumed[o] + 1})
			offering, changed = o, true
			break
		}
	}
	if offering == nil {
		offering = offerings[0]
	}
	if id := offeringIDOf(instanceType, offering); lo.HasKey(c.insufficient, id) {
		c.unavailable = lo.Assign(c.unavailable, map[offeringID]struct{}{id: {}})
		return nil, true, cloudprovider.NewInsufficientCapacityError(serrors.Wrap(fmt.Errorf("offering without capacity"),
			"instance-type", id.instanceType, "zone", id.zone, "capacity-type", id.capacityType))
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
	return created, changed, nil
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

// Offerings returns the provider's offering source, which resolves each NodeClass's instance types (resolve) on each
// Observe, and again on each setter and each Create that changes them, before it returns.
func (c *CloudProvider) Offerings() cloudprovider.OfferingSource { return c.source() }

// source returns the provider's offering source, built on first use.
func (c *CloudProvider) source() *offering.Source {
	c.offeringsOnce.Do(func() { c.offerings = offering.NewSource(c.resolve) })
	return c.offerings
}

// resolve returns the NodeClass's instance types: those SetInstanceTypesForNodeClass sets for it by name, or else those
// SetInstanceTypes or Reset sets, with the offerings Create found without capacity unavailable and the reservations it
// launched into consumed, each a copy of the provider's own, as reflecting the NodeClass's generation, or
// SetObservedGeneration's. It fails for a NodeClass SetErrorForNodeClass fails, and blocks while HoldInstanceTypes
// holds it. It reads only the NodeClass it's passed, as a provider does.
func (c *CloudProvider) resolve(ctx context.Context, nodeClass client.Object) (cloudprovider.InstanceTypes, int64, error) {
	name := nodeClass.GetName()
	c.itMu.RLock()
	held, ok := c.held[name]
	c.itMu.RUnlock()
	if ok {
		select {
		case <-held:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	c.itMu.RLock()
	defer c.itMu.RUnlock()
	if err, ok := c.errorsForNodeClass[name]; ok {
		return nil, 0, err
	}
	observed := nodeClass.GetGeneration()
	if g, ok := c.observedGenerations[name]; ok {
		observed = g
	}
	return lo.Map(c.instanceTypesOf(name), func(it *cloudprovider.InstanceType, _ int) *cloudprovider.InstanceType { return c.stateOf(it) }), observed, nil
}

// stateOf returns it with the offerings Create found without capacity unavailable and the reservations it launched
// into consumed: it itself when Create changed none of its offerings, and otherwise a copy.
func (c *CloudProvider) stateOf(it *cloudprovider.InstanceType) *cloudprovider.InstanceType {
	if len(c.unavailable) == 0 && len(c.consumed) == 0 {
		return it
	}
	changed := func(o *cloudprovider.Offering) bool {
		_, unavailable := c.unavailable[offeringIDOf(it, o)]
		return (unavailable && o.Available) || c.consumed[o] > 0
	}
	if !lo.ContainsBy(it.Offerings, changed) {
		return it
	}
	copied := &cloudprovider.InstanceType{Name: it.Name, Requirements: it.Requirements, Capacity: it.Capacity,
		VolumeAttachmentLimits: it.VolumeAttachmentLimits, DynamicResources: it.DynamicResources,
		AttributeBindings: it.AttributeBindings, Overhead: it.Overhead}
	copied.Offerings = lo.Map(it.Offerings, func(o *cloudprovider.Offering, _ int) *cloudprovider.Offering {
		if !changed(o) {
			return o
		}
		next := *o
		if _, unavailable := c.unavailable[offeringIDOf(it, o)]; unavailable {
			next.Available = false
		}
		next.ReservationCapacity = max(0, o.ReservationCapacity-c.consumed[o])
		return &next
	})
	return copied
}

// Holds returns whether HoldInstanceTypes holds the NodeClass named name, so that a write of it waits for no
// resolution.
func (c *CloudProvider) Holds(name string) bool {
	c.itMu.RLock()
	defer c.itMu.RUnlock()
	_, ok := c.held[name]
	return ok
}

// InstanceTypeList returns the instance types of every NodeClass SetInstanceTypesForNodeClass sets none for: those
// SetInstanceTypes or Reset sets. They're the instance types the provider holds, not copies: a spec that changes one
// changes a copy and sets it.
func (c *CloudProvider) InstanceTypeList() []*cloudprovider.InstanceType {
	return c.InstanceTypesForNodeClass("")
}

// InstanceTypesForNodePool returns the instance types of the NodePool's NodeClass, as InstanceTypesForNodeClass does,
// or InstanceTypeList for nil.
func (c *CloudProvider) InstanceTypesForNodePool(nodePool *v1.NodePool) []*cloudprovider.InstanceType {
	if nodePool == nil {
		return c.InstanceTypeList()
	}
	return c.InstanceTypesForNodeClass(lo.FromPtr(nodePool.Spec.Template.Spec.NodeClassRef).Name)
}

// InstanceTypesForNodeClass returns the instance types the provider holds for the NodeClass named name, in a slice of
// the caller's own, without what Create changed of them.
func (c *CloudProvider) InstanceTypesForNodeClass(name string) []*cloudprovider.InstanceType {
	c.itMu.RLock()
	defer c.itMu.RUnlock()
	return slices.Clone(c.instanceTypesOf(name))
}

func (c *CloudProvider) instanceTypesOf(nodeClass string) []*cloudprovider.InstanceType {
	if its, ok := c.instanceTypesForNodeClass[nodeClass]; ok {
		return its
	}
	return c.instanceTypeList
}

// SetInstanceTypes sets the instance types of every NodeClass SetInstanceTypesForNodeClass sets none for, or a new set
// of DefaultInstanceTypes for nil, and returns once the offering source has resolved every NodeClass again. The provider
// owns them from then on: a spec changes a copy and sets it again.
func (c *CloudProvider) SetInstanceTypes(instanceTypes []*cloudprovider.InstanceType) {
	if instanceTypes == nil {
		instanceTypes = DefaultInstanceTypes()
	}
	c.setInstanceTypes("", func() { c.instanceTypeList = instanceTypes })
}

// SetInstanceTypesForNodeClass sets the instance types of the NodeClass named name, and returns once the offering
// source has resolved it again.
func (c *CloudProvider) SetInstanceTypesForNodeClass(name string, instanceTypes []*cloudprovider.InstanceType) {
	c.setInstanceTypes(name, func() {
		c.instanceTypesForNodeClass = lo.Assign(c.instanceTypesForNodeClass, map[string][]*cloudprovider.InstanceType{name: instanceTypes})
	})
}

// SetErrorForNodeClass makes the offering source fail to resolve the NodeClass named name with err, or stop failing for
// nil, and returns once it has resolved it again.
func (c *CloudProvider) SetErrorForNodeClass(name string, err error) {
	c.setInstanceTypes(name, func() {
		if err == nil {
			delete(c.errorsForNodeClass, name)
			return
		}
		c.errorsForNodeClass = lo.Assign(c.errorsForNodeClass, map[string]error{name: err})
	})
}

// SetObservedGeneration makes generation the generation of the NodeClass named name the provider has observed, as a
// provider that hasn't observed a NodeClass's spec yet does: the source resolves it as reflecting that generation. It
// returns once the source has resolved it again.
func (c *CloudProvider) SetObservedGeneration(name string, generation int64) {
	c.setInstanceTypes(name, func() { c.observedGenerations = lo.Assign(c.observedGenerations, map[string]int64{name: generation}) })
}

// ClearObservedGeneration makes the provider observe every generation of the NodeClass named name again, and returns
// once the source has resolved it again.
func (c *CloudProvider) ClearObservedGeneration(name string) {
	c.setInstanceTypes(name, func() { delete(c.observedGenerations, name) })
}

// SetInsufficientCapacity makes each Create that launches into the instance type's offering of the zone and capacity
// type fail with an InsufficientCapacityError, which makes the offering unavailable in the offering source before the
// Create returns, until Reset.
func (c *CloudProvider) SetInsufficientCapacity(instanceType, zone, capacityType string) {
	c.itMu.Lock()
	defer c.itMu.Unlock()
	c.insufficient = lo.Assign(c.insufficient, map[offeringID]struct{}{{instanceType: instanceType, zone: zone, capacityType: capacityType}: {}})
}

// EmitInstanceTypeChange resolves the NodeClass named name, or every NodeClass for "", again without changing what it
// resolves to, as a provider refreshes a NodeClass out of band, and returns once the source has.
func (c *CloudProvider) EmitInstanceTypeChange(name string) {
	c.setInstanceTypes(name, func() {})
}

// HoldInstanceTypes makes the source's resolution of the NodeClass named name block until the returned func is called,
// or its ctx is done, as a provider whose answer is slow does, so that a spec can hold the NodeClass pending. Release
// may be called more than once, and Reset releases every hold. While it's held, a setter doesn't resolve it again, and
// Holds is true for it, so a write through env.Client doesn't wait for it.
func (c *CloudProvider) HoldInstanceTypes(name string) (release func()) {
	c.itMu.Lock()
	defer c.itMu.Unlock()
	ch := make(chan struct{})
	c.held = lo.Assign(c.held, map[string]chan struct{}{name: ch})
	var once sync.Once
	return func() {
		once.Do(func() {
			c.itMu.Lock()
			defer c.itMu.Unlock()
			if c.held[name] == ch {
				delete(c.held, name)
				close(ch)
			}
		})
	}
}

// setInstanceTypes changes the instance types with set, then resolves the NodeClass named name, or every NodeClass for
// "", again, and returns once the source has.
func (c *CloudProvider) setInstanceTypes(name string, set func()) {
	c.itMu.Lock()
	set()
	c.itMu.Unlock()
	c.refresh(context.Background(), name)
}

// refresh resolves each NodeClass the source has observed named name, or every one for "", that HoldInstanceTypes
// doesn't hold, again. A held one resolves what's set once it's released.
func (c *CloudProvider) refresh(ctx context.Context, name string) {
	for _, ref := range c.source().NodeClasses() {
		if (name == "" || ref.Name == name) && !c.Holds(ref.Name) {
			_ = c.source().Refresh(ctx, ref)
		}
	}
}

// DefaultInstanceTypes are the instance types the fake reports when a suite sets none: new ones on each call, which
// NewCloudProvider, Reset and SetInstanceTypes(nil) each make once.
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
