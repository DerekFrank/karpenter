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
	// itMu guards the instance types InstanceTypes reports, which only the setters change, each emitting the NodeClasses
	// it changes on InstanceTypeChanges.
	itMu sync.RWMutex
	// instanceTypeList are the instance types of every NodeClass, unless instanceTypesForNodeClass sets a NodeClass's:
	// one set of DefaultInstanceTypes until SetInstanceTypes sets others.
	instanceTypeList []*cloudprovider.InstanceType
	// instanceTypesForNodeClass and errorsForNodeClass are what InstanceTypes returns for a NodeClass, by name. A suite
	// that gives a NodePool instance types of its own gives it a NodeClass of its own.
	instanceTypesForNodeClass map[string][]*cloudprovider.InstanceType
	errorsForNodeClass        map[string]error
	// observedGenerations are the NodeClass generations InstanceTypes reports, by NodeClass name, for a provider that
	// hasn't observed a NodeClass's spec yet. A NodeClass without one reports its own generation.
	observedGenerations map[string]int64
	// held are the NodeClasses whose InstanceTypes blocks until its channel closes, by name.
	held    map[string]chan struct{}
	changes instanceTypeChanges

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
		instanceTypeList:          DefaultInstanceTypes(),
		instanceTypesForNodeClass: map[string][]*cloudprovider.InstanceType{},
		errorsForNodeClass:        map[string]error{},
		observedGenerations:       map[string]int64{},
	}
}

// Reset is for BeforeEach calls in testing to reset the tracking of CreateCalls. It resets the instance types to one
// new set of DefaultInstanceTypes, with no errors or observed generations, and emits every NodeClass, as
// SetInstanceTypes does.
func (c *CloudProvider) Reset() {
	c.setInstanceTypes("", func() {
		c.instanceTypeList = DefaultInstanceTypes()
		c.instanceTypesForNodeClass = map[string][]*cloudprovider.InstanceType{}
		c.errorsForNodeClass = map[string]error{}
		c.observedGenerations = map[string]int64{}
		for _, release := range c.held {
			close(release)
		}
		c.held = nil
	})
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
	instanceTypes := lo.Filter(c.InstanceTypesForNodeClass(lo.FromPtr(nodeClaim.Spec.NodeClassRef).Name), func(i *cloudprovider.InstanceType, _ int) bool {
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

// InstanceTypes returns the NodeClass's instance types: those SetInstanceTypesForNodeClass sets for it by name, or else
// those SetInstanceTypes or Reset sets. It reads only the NodeClass it's passed, as a provider
// does.
func (c *CloudProvider) InstanceTypes(ctx context.Context, nodeClass client.Object) (cloudprovider.InstanceTypeSet, error) {
	name := nodeClass.GetName()
	c.itMu.RLock()
	held, ok := c.held[name]
	c.itMu.RUnlock()
	if ok {
		select {
		case <-held:
		case <-ctx.Done():
			return cloudprovider.InstanceTypeSet{}, ctx.Err()
		}
	}
	c.itMu.RLock()
	defer c.itMu.RUnlock()
	if err, ok := c.errorsForNodeClass[name]; ok {
		return cloudprovider.InstanceTypeSet{}, err
	}
	generation := nodeClass.GetGeneration()
	if g, ok := c.observedGenerations[name]; ok {
		generation = g
	}
	return cloudprovider.InstanceTypeSet{Items: c.instanceTypesOf(name), ObservedGeneration: generation}, nil
}

// Reports returns whether InstanceTypes reports a set for the NodeClass named name at generation: it isn't held, no
// error is set for it, and no observed generation other than generation.
func (c *CloudProvider) Reports(name string, generation int64) bool {
	c.itMu.RLock()
	defer c.itMu.RUnlock()
	if _, ok := c.held[name]; ok {
		return false
	}
	if _, ok := c.errorsForNodeClass[name]; ok {
		return false
	}
	if g, ok := c.observedGenerations[name]; ok {
		return g == generation
	}
	return true
}

// InstanceTypeList returns the instance types of every NodeClass SetInstanceTypesForNodeClass sets none for: those
// SetInstanceTypes or Reset sets. They're the instance types the provider reports, not copies: a
// spec that changes one changes a copy and sets it.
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

// InstanceTypesForNodeClass returns the instance types InstanceTypes reports for the NodeClass named name, in a slice of
// the caller's own.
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
// of DefaultInstanceTypes for nil, and emits every NodeClass. The provider owns them from then on: a spec changes a copy
// and sets it again.
func (c *CloudProvider) SetInstanceTypes(instanceTypes []*cloudprovider.InstanceType) {
	if instanceTypes == nil {
		instanceTypes = DefaultInstanceTypes()
	}
	c.setInstanceTypes("", func() { c.instanceTypeList = instanceTypes })
}

// SetInstanceTypesForNodeClass sets the instance types of the NodeClass named name, and emits it.
func (c *CloudProvider) SetInstanceTypesForNodeClass(name string, instanceTypes []*cloudprovider.InstanceType) {
	c.setInstanceTypes(name, func() {
		c.instanceTypesForNodeClass = lo.Assign(c.instanceTypesForNodeClass, map[string][]*cloudprovider.InstanceType{name: instanceTypes})
	})
}

// SetErrorForNodeClass makes InstanceTypes fail for the NodeClass named name with err, or stop failing for nil, and
// emits it.
func (c *CloudProvider) SetErrorForNodeClass(name string, err error) {
	c.setInstanceTypes(name, func() {
		if err == nil {
			delete(c.errorsForNodeClass, name)
			return
		}
		c.errorsForNodeClass = lo.Assign(c.errorsForNodeClass, map[string]error{name: err})
	})
}

// SetObservedGeneration makes InstanceTypes report generation as the generation of the NodeClass named name it
// observed, as a provider that hasn't observed a NodeClass's spec yet does, and emits it.
func (c *CloudProvider) SetObservedGeneration(name string, generation int64) {
	c.setInstanceTypes(name, func() { c.observedGenerations = lo.Assign(c.observedGenerations, map[string]int64{name: generation}) })
}

// ClearObservedGeneration makes InstanceTypes report the generation of the NodeClass named name it's passed again, and
// emits it.
func (c *CloudProvider) ClearObservedGeneration(name string) {
	c.setInstanceTypes(name, func() { delete(c.observedGenerations, name) })
}

// EmitInstanceTypeChange emits the NodeClass named name, or every NodeClass for "", without changing what InstanceTypes
// reports, as a provider emits a NodeClass whose instance types it recomputes out of band, and returns once each
// registered await has observed it, as a setter does.
func (c *CloudProvider) EmitInstanceTypeChange(name string) {
	c.setInstanceTypes(name, func() {})
}

// HoldInstanceTypes makes InstanceTypes for the NodeClass named name block until the returned func is called, or its
// ctx is done, as a provider whose answer is slow does, so that a spec can hold the NodeClass's instance types pending.
// Release may be called more than once, and Reset releases every hold. While it's held, Reports is false for it, so a
// write through env.Client doesn't wait for it to be published.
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

// AwaitInstanceTypeChanges registers await, which each setter calls with the NodeClass it changes, or "" for every
// NodeClass, once it has changed it and before it emits the change: InstanceTypes reports the change to whatever reads
// it from then on. The func await returns is called once the setter has emitted the change, and returns once the change
// is observed, so that a setter returns once its change is. It returns a func that unregisters await.
func (c *CloudProvider) AwaitInstanceTypeChanges(await func(name string) func()) func() {
	return c.changes.register(await)
}

// setInstanceTypes changes the instance types with set, calls each registered await, then emits the NodeClass named
// name, or every NodeClass for "", and returns once each await has observed the change.
func (c *CloudProvider) setInstanceTypes(name string, set func()) {
	c.itMu.Lock()
	set()
	c.itMu.Unlock()
	waits := c.changes.changed(name)
	c.changes.emit(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	for _, wait := range waits {
		wait()
	}
}

// InstanceTypeChanges emits the NodeClasses each setter changes, as a provider emits the NodeClasses whose instance
// types change out of band. It stops emitting to a queue once the ctx it's started with is done.
func (c *CloudProvider) InstanceTypeChanges() source.TypedSource[reconcile.Request] {
	return source.Func(func(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		c.changes.add(ctx, queue)
		return nil
	})
}

// instanceTypeChanges are the queues InstanceTypeChanges started on, and the awaits the setters call.
type instanceTypeChanges struct {
	mu     sync.Mutex
	queues map[*workqueue.TypedRateLimitingInterface[reconcile.Request]]struct{}
	awaits map[*func(string) func()]struct{}
}

func (i *instanceTypeChanges) add(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.queues == nil {
		i.queues = map[*workqueue.TypedRateLimitingInterface[reconcile.Request]]struct{}{}
	}
	key := &q
	i.queues[key] = struct{}{}
	context.AfterFunc(ctx, func() {
		i.mu.Lock()
		defer i.mu.Unlock()
		delete(i.queues, key)
	})
}

func (i *instanceTypeChanges) emit(r reconcile.Request) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for q := range i.queues {
		(*q).Add(r)
	}
}

func (i *instanceTypeChanges) register(await func(string) func()) func() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.awaits == nil {
		i.awaits = map[*func(string) func()]struct{}{}
	}
	key := &await
	i.awaits[key] = struct{}{}
	return func() {
		i.mu.Lock()
		defer i.mu.Unlock()
		delete(i.awaits, key)
	}
}

// changed calls each await with the NodeClass a setter changed, before it emits it, and returns the waits they return.
func (i *instanceTypeChanges) changed(name string) []func() {
	i.mu.Lock()
	awaits := make([]func(string) func(), 0, len(i.awaits))
	for await := range i.awaits {
		awaits = append(awaits, *await)
	}
	i.mu.Unlock()
	return lo.Map(awaits, func(await func(string) func(), _ int) func() { return await(name) })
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
