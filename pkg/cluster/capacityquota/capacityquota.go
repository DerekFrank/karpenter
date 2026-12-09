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

package capacityquota

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/holds"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about each CapacityQuota, on its entry, by name.
//
// +state:derived:store=CapacityQuota,key=string,object=*autoscalingv1beta1.CapacityQuota
type Derived struct {
	// Enforced is the quota Karpenter enforces from the CapacityQuota's spec, or nil for a spec whose selector is
	// invalid, derived from the CapacityQuota's own object (enforcedQuota). Used counts against it.
	Enforced *Quota
	// Used is what counts against the quota: for each NodeClaim the quota's enforced selector selects, its launch
	// capacity (launchCapacity), its status.capacity once it has launched and before then the largest capacity among
	// the instance types it could launch as, and one resources.Node, fed by the NodeClaim store; and for each Node
	// without a NodePool label the selector selects, its capacity and one resources.Node, fed by the Node store. A
	// NodeClaim counts against each quota it may be selected by (Quota.Selects): by its spec.requirements until its Node
	// registers, and by its Node's labels from then on. A NodeClaim stops counting once it has a deletionTimestamp or
	// its DisruptionReason condition is true, as it does in NodePoolFields.Usage. A NodeClaim a controller holds for
	// (Reserve) counts what's held in its place until it counts a capacity: the most it could launch with, and one
	// resources.Node, against every quota it may match. Admission reads only this.
	//
	// +state:holds
	Used resources.Resources // bounded: resource names
	// Counted is what the NodeClaims and Nodes count by their status.capacity: Used without what's held or what an
	// in-flight NodeClaim could launch with. Used less Counted is what counts for NodeClaims that don't count their
	// launched capacity yet (QuotaHeld).
	Counted resources.Resources // bounded: resource names
}

// Quota is a CapacityQuota as Karpenter enforces it: its limits and selector, built once per generation of the
// CapacityQuota and shared; never modify one.
type Quota struct {
	Name string
	// Limits are the quota's spec.limits.resources.
	Limits corev1.ResourceList

	// uid and generation are the CapacityQuota's, which name the spec the quota is built from: a CapacityQuota's status
	// is a subresource, so its generation moves with its spec alone.
	uid        types.UID
	generation int64
	// requirements are the selector as node requirements.
	requirements scheduling.Requirements
}

// Equal returns whether the quotas are built from one spec of one CapacityQuota, by its UID and generation, so that a
// write that leaves the spec as it is, such as a status patch, keeps the derived quota and re-checks nothing. Two nil
// quotas, of invalid selectors, are equal.
func (q *Quota) Equal(o *Quota) bool {
	if q == nil || o == nil {
		return q == o
	}
	return q.uid == o.uid && q.generation == o.generation
}

// Generation is the generation of the CapacityQuota the quota is built from.
func (q *Quota) Generation() int64 { return q.generation }

// Selects returns whether the quota selects the node: whether the node's requirements are compatible with the
// quota's selector, with a well known label they leave open taking any value while the node isn't complete, since a
// NodeClaim's requirements leave open a label such as its zone until it launches, and a custom label they don't
// define won't be on the node. A complete node's requirements are its labels, so a missing key is an absent label.
func (q *Quota) Selects(view nodeclaim.NodeView) bool {
	if view.Complete() {
		return view.Requirements().IsCompatible(q.requirements)
	}
	return view.Requirements().IsCompatible(q.requirements, scheduling.AllowUndefinedWellKnownLabels)
}

// MayMatch returns whether a node launched with these requirements may be one the quota selects, as Selects does for
// a node that isn't complete.
func (q *Quota) MayMatch(requirements scheduling.Requirements) bool {
	return requirements.IsCompatible(q.requirements, scheduling.AllowUndefinedWellKnownLabels)
}

// MayMatchAny returns whether a node launched with any of these requirements may be one the quota selects.
func (q *Quota) MayMatchAny(requirements []scheduling.Requirements) bool {
	return lo.ContainsBy(requirements, q.MayMatch)
}

// LaunchRequirements returns the requirements of a node launched as each of these instance types under requirements,
// to tell which quotas a NodeClaim that hasn't launched may match.
func LaunchRequirements(requirements scheduling.Requirements, instanceTypes []*cloudprovider.InstanceType) []scheduling.Requirements {
	return lo.Map(instanceTypes, func(it *cloudprovider.InstanceType, _ int) scheduling.Requirements {
		r := scheduling.NewRequirements(requirements.Values()...)
		r.Add(it.Requirements.Values()...)
		return r
	})
}

// SelectorError returns why a CapacityQuota's selector is invalid, or nil for a valid one, which Karpenter enforces.
// An empty or missing selector is valid, and selects every node.
func SelectorError(capacityQuota *autoscalingv1beta1.CapacityQuota) error {
	if s := capacityQuota.Spec.Selector; s != nil {
		if _, err := metav1.LabelSelectorAsSelector(s); err != nil {
			return fmt.Errorf("parsing selector, %w", err)
		}
	}
	return nil
}

// enforcedQuota is a CapacityQuota's contribution to its own entry's Enforced: the quota built from its spec, at its
// UID and generation, or nil for a selector SelectorError rejects, which the CapacityQuota's SelectorValid condition
// reports.
func enforcedQuota(_ string, t state.Object[*autoscalingv1beta1.CapacityQuota]) state.Value[*Quota] {
	capacityQuota := t.Object
	if SelectorError(capacityQuota) != nil {
		return state.Value[*Quota]{}
	}
	q := &Quota{
		Name:         capacityQuota.Name,
		Limits:       corev1.ResourceList{},
		uid:          capacityQuota.UID,
		generation:   capacityQuota.Generation,
		requirements: scheduling.NewRequirements(),
	}
	for name, quantity := range capacityQuota.Spec.Limits.Resources {
		q.Limits[corev1.ResourceName(name)] = quantity
	}
	if s := capacityQuota.Spec.Selector; s != nil {
		for key, value := range s.MatchLabels {
			q.requirements.Add(scheduling.NewRequirement(key, corev1.NodeSelectorOpIn, value))
		}
		for _, e := range s.MatchExpressions {
			q.requirements.Add(scheduling.NewRequirement(e.Key, corev1.NodeSelectorOperator(e.Operator), e.Values...))
		}
	}
	return state.Value[*Quota]{V: q}
}

// ownQuota keys a CapacityQuota's enforced quota to its own entry.
func ownQuota(name string, _ state.Object[*autoscalingv1beta1.CapacityQuota]) string { return name }

// selects returns whether q, nil for a quota that isn't enforced, selects the node.
func selects(q *Quota, view nodeclaim.NodeView) bool { return q != nil && q.Selects(view) }

// nodeClaimQuotaUsage is a NodeClaim's contribution to a quota's Used: its launch capacity (launchCapacity) and one
// resources.Node. It covers what's held for the NodeClaim once it counts a capacity (resources.Resources.Covers), the
// largest it could launch with or its launched capacity; until then what's held, the most it could launch with,
// counts in its place, and a NodeClaim that goes before it counts one ends the hold.
func nodeClaimQuotaUsage(_ string, q quotaInputs) resources.Resources {
	return quotaUsage(q.launchCapacity())
}

// nodeClaimCountedUsage is a NodeClaim's contribution to a quota's Counted: its status.capacity and one
// resources.Node.
func nodeClaimCountedUsage(_ string, q quotaInputs) resources.Resources {
	return quotaUsage(q.nodeClaim.Status.Capacity)
}

// quotaInputs is the subset of a NodeClaim's entry its quota DerivedFields read: the NodeClaim, its Node and that Node's
// requirements, which decide the quotas it counts against (quotaSelector), and its LaunchCapacity, which it counts
// until it launches (launchCapacity), so that a write of its entry that moves none of them, such as a pod binding to its
// Node, which moves the Node's usage alone, recomputes neither.
type quotaInputs struct {
	nodeClaim    *v1.NodeClaim
	node         *corev1.Node
	requirements scheduling.SharedRequirements
	largest      resources.Resources // bounded: resource names; its Derived.LaunchCapacity
}

func quotaInputsOf(_ string, e nodeclaim.Entry) quotaInputs {
	return quotaInputs{nodeClaim: e.Object, node: e.Derived.Linked.Node, requirements: e.Derived.Linked.Requirements,
		largest: e.Derived.LaunchCapacity}
}

// Equal compares the objects and the derived values by reference: each is a new value on each change, never changed
// once stored.
func (q quotaInputs) Equal(o quotaInputs) bool {
	return q.nodeClaim == o.nodeClaim && q.node == o.node && q.requirements.Same(o.requirements) &&
		same(q.largest, o.largest)
}

// launchCapacity is launchCapacity of the entry q is the subset of.
func (q quotaInputs) launchCapacity() corev1.ResourceList {
	if capacity := q.nodeClaim.Status.Capacity; len(capacity) > 0 {
		return capacity
	}
	return corev1.ResourceList(q.largest)
}

// view is the NodeClaim's view as Quota.Selects reads it: ViewOfNodeClaim's, without the usage and the daemon overhead
// it doesn't read.
func (q quotaInputs) view() nodeclaim.NodeView {
	return nodeclaim.ViewOfLinked(q.nodeClaim, q.node, q.requirements)
}

// nodeQuotaUsage is a Node's contribution to a quota's Used: its capacity and one resources.Node.
func nodeQuotaUsage(_ string, e node.Entry) resources.Resources {
	return quotaUsage(e.Object.Status.Capacity)
}

// oneNode is the resources.Node of one node, parsed once rather than on each of the contributions that compute it.
var oneNode = resource.MustParse("1")

func quotaUsage(capacity corev1.ResourceList) resources.Resources {
	return resources.Resources(lo.Assign(capacity, corev1.ResourceList{resources.Node: oneNode}))
}

// enforcedField, usedField and countedField are the fields of a quota's entry its DerivedFields write.
func enforcedField(f *Derived) **Quota             { return &f.Enforced }
func usedField(f *Derived) *resources.Resources    { return &f.Used }
func countedField(f *Derived) *resources.Resources { return &f.Counted }

// CapacityQuotas holds each CapacityQuota's entry, by name, and what's held against them. A DerivedField from the
// CapacityQuota store onto itself derives each entry's Enforced quota from its spec. A DerivedField from the NodeClaim
// store and one from the Node store count each source against every quota whose enforced selector selects it, into
// Used, keyed by a quotaSelector, and the NodeClaims' holds what's reserved for NodeClaims about to be created, against
// every quota each may match at once; two more count the same into Counted, without holds. A change of an enforced
// quota, a quota appearing, or going, re-checks every source against that quota in the commit that writes it, so no
// reader sees a quota enforced without what it selects counted.
type Store struct {
	Reader
	// quotas is the CapacityQuota object store, which follows the overlay once State.Register starts it with the
	// CapacityQuota feature gate, and which the DerivedFields feed.
	quotas *objectStore
	// follows is whether State.Register starts the CapacityQuota store, which it does with the CapacityQuota feature
	// gate, read once as the state is built.
	follows bool
	// used holds Used for NodeClaims about to be created.
	used *state.Holds[string, string, *autoscalingv1beta1.CapacityQuota, Derived, resources.Resources]
}

var (
	// byEnforced indexes the quotas by their enforced quota, so that a change of one re-checks the quotaSelectors.
	byEnforced = state.IndexOn(func(_ string, e Entry) []*Quota {
		return lo.Ternary(e.Derived.Enforced != nil, []*Quota{e.Derived.Enforced}, nil)
	})
	// byLabels is the quotas' label index, through which a quotaSelector resolves every quota, post-filtered by
	// whether its enforced quota selects the node.
	byLabels = state.LabelIndexOn[string, *autoscalingv1beta1.CapacityQuota, Derived]()
	// enforced derives each quota's Enforced from its own spec.
	enforced = state.DeriveFromSelf(func(_ string, e Entry) state.Object[*autoscalingv1beta1.CapacityQuota] {
		return state.Object[*autoscalingv1beta1.CapacityQuota]{Object: e.Object}
	}, ownQuota, enforcedQuota, enforcedField)
)

// New returns the CapacityQuotas' entries, derived from the NodeClaim and Node stores. Its CapacityQuota store follows
// from, the newest version of each CapacityQuota, only with the CapacityQuota feature gate.
func New(follows bool, clk clock.Clock, from *overlay.Source, nodeClaims *nodeclaim.Store, nodes *node.Store) *Store {
	// Used reads the instance types an in-flight NodeClaim could launch as from its own entry, so that a publish of one
	// that moves them recounts it one hop later. The NodeClaims' DerivedField of Used is the first, so it's the one
	// Used's holds are for.
	inputs := state.SubsetOf(nodeClaims.Reader, quotaInputsOf)
	quotas := state.NewObjectStore[string, *autoscalingv1beta1.CapacityQuota, Derived](from, state.WithClock(clk),
		state.WithIndex(byEnforced), state.WithIndex(byLabels),
		state.WithDerived(state.DerivedFieldOf[string, *autoscalingv1beta1.CapacityQuota](inputs, nodeClaimQuotas, nodeClaimQuotaUsage, usedField,
			state.OnExpire(holds.CountExpiry(metrics.CapacityQuotaClaimStore)))),
		state.WithDerived(state.DerivedFieldOf[string, *autoscalingv1beta1.CapacityQuota](state.EntrySubset(nodes.Reader), nodeQuotas, nodeQuotaUsage, usedField)),
		state.WithDerived(state.DerivedFieldOf[string, *autoscalingv1beta1.CapacityQuota](inputs, nodeClaimQuotas, nodeClaimCountedUsage, countedField)),
		state.WithDerived(state.DerivedFieldOf[string, *autoscalingv1beta1.CapacityQuota](state.EntrySubset(nodes.Reader), nodeQuotas, nodeQuotaUsage, countedField)),
		state.WithDerived(enforced))
	return &Store{Reader: quotas.Reader, quotas: quotas, follows: follows, used: Fields.Used.Holds(quotas)}
}

// nodeClaimQuotas are the quotas a NodeClaim counts against: those whose enforced selector selects its node, while it
// counts.
func nodeClaimQuotas(_ string, q quotaInputs) state.GenericSelector[string] {
	if nodeclaim.DeletingForLimits(q.nodeClaim) {
		return nil
	}
	return quotaSelector(q.view())
}

// nodeQuotas are the quotas a Node Karpenter doesn't manage counts against: those whose enforced selector selects it.
// A Node with a NodeClaim owner reference or a NodePool label counts through its NodeClaim (Unmanaged).
func nodeQuotas(_ string, e node.Entry) state.GenericSelector[string] {
	if !node.Unmanaged(e.Object) {
		return nil
	}
	return quotaSelector(nodeclaim.ViewOfNode(e))
}

// quotaSelector is the quotas a node counts against: those whose enforced quota selects its view (Quota.Selects), by
// its spec.requirements, a "may match", until its Node registers, and by its Node's labels from then on. It resolves
// every quota through the quotas' label index, post-filtered by quotaFilter, and registers on any quota's enforced
// quota (byEnforced): a quota's change re-checks that quota alone against each node, as the sweep of every source that
// quota moved, in the commit that writes it.
func quotaSelector(view nodeclaim.NodeView) state.GenericSelector[string] {
	return state.MatchingLabels(byLabels, quotaFilter{view: view}, labels.Everything())
}

// quotaFilter keeps the quotas whose enforced quota selects the node's view.
type quotaFilter struct{ view nodeclaim.NodeView }

// Matches returns whether the quota's enforced quota, as the store holds it, selects the node.
func (q quotaFilter) Matches(_ string, e Entry) bool { return selects(e.Derived.Enforced, q.view) }

func (q quotaFilter) Terms() []state.Term { return []state.Term{state.AnyTerm(byEnforced)} }

// Equal compares what Selects reads of the views: whether each is complete, and the Node's requirements, by reference,
// for a complete one, or the NodeClaim's spec.requirements for one that isn't, so that a write of the node that leaves
// them as they were, such as a pod bound to it, resolves nothing again.
func (q quotaFilter) Equal(x quotaFilter) bool {
	if x.view.Complete() != q.view.Complete() {
		return false
	}
	if q.view.Complete() {
		return q.view.Requirements().Same(x.view.Requirements())
	}
	return nodeclaim.SameRequirements(q.view.NodeClaim().Spec.Requirements, x.view.NodeClaim().Spec.Requirements)
}

// Quotas returns the quotas Karpenter enforces, sorted by name. They're shared; never modify one.
func (s *Store) Quotas() []*Quota {
	var quotas []*Quota
	for _, e := range s.quotas.List(client.UnsafeDisableDeepCopy) {
		if q := e.Derived.Enforced; q != nil {
			quotas = append(quotas, q)
		}
	}
	slices.SortFunc(quotas, func(a, b *Quota) int { return strings.Compare(a.Name, b.Name) })
	return quotas
}

// Synced returns whether the CapacityQuota store has applied its first List, which covers its DerivedFields, the enforced
// quota of each CapacityQuota among them. Each CapacityQuota the store held once synced has its quota derived before
// the store reports synced, and an enforced quota counts what it selects in the commit that enforces it, so there's
// no window in which a CapacityQuota is held but not enforced, or enforced but not counting.
func (s *Store) Synced() bool { return s.quotas.Synced() }

// QuotaRefusal is why Reserve refused: the quota's limits, or, with NotSynced, a quota that was enforced as Reserve
// chose it and isn't as it admits, such as one whose spec changed to an invalid selector. A caller retries a refusal
// that isn't synced, rather than treating it as a limit the NodeClaim doesn't fit.
type Refusal struct {
	// Quota is the name of the quota that refused.
	Quota string
	// NotSynced is whether the quota wasn't enforced as Reserve admitted.
	NotSynced bool
}

func (r *Refusal) Error() string {
	if r.NotSynced {
		return fmt.Sprintf("capacityquota %s isn't synced", r.Quota)
	}
	return fmt.Sprintf("capacityquota %s refused", r.Quota)
}

// Reserve holds value, the most a NodeClaim could launch with and one resources.Node, as the contribution of the
// NodeClaim nodeClaimName, which a caller is about to create, to the Used of every enforced quota a NodeClaim launched
// with any of requirements may match, all or none, under the quota store's lock, without a quota's Used exceeding a
// limit, and returns the hold, nil if no quota may match. A refusal holds nothing, and names the first quota, in name
// order, that refused: a NotSynced one for a quota that isn't enforced as it admits. Once the
// NodeClaim counts a capacity, the largest it could launch with or its launched capacity (launchCapacity), its own
// contribution replaces the hold in the commit that counts it. Until then the hold follows the NodeClaim's
// quotaSelector once the NodeClaim exists, as every selector DerivedField's hold follows its source's selector.
// replacing names NodeClaims that count now and stop counting before the new one launches, such as the candidates a
// disruption command replaces, so what they count is credited. The caller Releases the hold if the create definitely
// failed, and otherwise leaves it to ReservationTTL.
func (s *Store) Reserve(nodeClaimName string, requirements []scheduling.Requirements, value corev1.ResourceList, replacing []string) (*state.Hold, *Refusal) {
	var names []string
	for _, q := range s.Quotas() {
		if q.MayMatchAny(requirements) {
			names = append(names, q.Name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	synced := true
	hold, refusedBy, ok := s.used.Reserve(nodeClaimName, names,
		func(resources.Resources, bool) resources.Resources { return resources.Resources(value) },
		nodepool.ReservationTTL, replacing, func(_ string, e Entry) bool {
			// The store's lock is held, so Enforced is the quota the entry enforces now, counting what it selects.
			if e.Derived.Enforced == nil {
				synced = false
				return false
			}
			return holds.WithinLimits(e.Derived.Enforced.Limits, corev1.ResourceList(e.Derived.Used))
		})
	if !ok {
		// A refused Reserve's hold is nil.
		return hold, &Refusal{Quota: refusedBy, NotSynced: !synced}
	}
	return hold, nil
}

// QuotaHeld returns what counts against the quota beyond what its NodeClaims and Nodes count by their status.capacity:
// its Used less its Counted, which is the most each NodeClaim held for, or in flight, could launch with, less what the
// NodeClaim counts by its status.capacity.
// It drops the resources it holds none of.
func Held(f Derived) corev1.ResourceList {
	return holds.Beyond(corev1.ResourceList(f.Used), corev1.ResourceList(f.Counted))
}

// same returns whether two maps or two slices are the same one, by reference.
func same(a, b any) bool { return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() }

// Follows returns whether the store follows its source, with the CapacityQuota feature gate, so that State.Register
// starts it.
func (s *Store) Follows() bool { return s.follows }

// Start runs the CapacityQuota object store, which State.Register adds to the manager while it Follows.
func (s *Store) Start(ctx context.Context) error { return s.quotas.Start(ctx) }

// Close closes the CapacityQuota store.
func (s *Store) Close() { s.quotas.Close() }
