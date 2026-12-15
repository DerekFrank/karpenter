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
	"fmt"
	"slices"
	"strings"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/permits"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

// Derived are the fields derived about each CapacityQuota, on its entry, by name.
//
// +state:derived:store=CapacityQuota,key=string,object=*autoscalingv1beta1.CapacityQuota
type Derived struct {
	// Enforced is the quota Karpenter enforces from the CapacityQuota's spec, or nil for a spec whose selector is
	// invalid, derived from the CapacityQuota's own object (enforcedQuota). Used counts against it.
	Enforced *Quota
	// Used is what counts against the quota: for each NodeClaim the quota's enforced selector selects, its
	// status.capacity, empty while it's in flight, and one resources.Node, fed by the NodeClaim store; and for each Node
	// without a NodePool label the selector selects, its capacity and one resources.Node, fed by the Node store. A
	// NodeClaim counts against each quota it may be selected by (Quota.Selects): by its spec.requirements until its Node
	// registers, and by its Node's labels from then on. A NodeClaim stops counting once it has a deletionTimestamp or
	// its DisruptionReason condition is true, as it does in nodepool.Fields.Usage. A NodeClaim a controller is permitted
	// (RequestPermit) counts its permit in its place until it counts a capacity: the most it could launch with, and one
	// resources.Node, against every quota it may match. Admission reads only this.
	//
	// +state:permits
	Used nodeclaim.LimitUsage
	// Counted is what the NodeClaims and Nodes Used counts count by their status.capacity alone, a NodeClaim in flight
	// counting one resources.Node (nodeclaim.NodeClaimStatusUsage), against the same quotas. Used less it is what's
	// permitted for NodeClaims about to be created or in flight (Permitted).
	Counted nodeclaim.LimitUsage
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

// nodeClaimQuotaUsage is a NodeClaim's contribution to a quota's Used, its nodeclaim.NodeClaimLimitUsage, which
// replaces its permit as a NodePool's Usage does: nothing until the NodeClaim has launched.
func nodeClaimQuotaUsage(_ string, q quotaInputs) nodeclaim.LimitUsage {
	return nodeclaim.NodeClaimLimitUsage(q.nodeClaim)
}

// nodeClaimQuotaCounted is a NodeClaim's contribution to a quota's Counted, its nodeclaim.NodeClaimStatusUsage.
func nodeClaimQuotaCounted(_ string, q quotaInputs) nodeclaim.LimitUsage {
	return nodeclaim.NodeClaimStatusUsage(q.nodeClaim)
}

// quotaInputs is the subset of a NodeClaim's entry its quota Derivers read: the NodeClaim, and its Node and that
// Node's requirements, which decide the quotas it counts against (quotaSelector), so that a write of its entry that
// moves none of them, such as a pod binding to its Node, which moves the Node's usage alone, recomputes neither.
//
// +state:equal
type quotaInputs struct {
	nodeClaim    *v1.NodeClaim
	node         *corev1.Node
	requirements scheduling.SharedRequirements
}

func quotaInputsOf(_ string, e nodeclaim.Entry) quotaInputs {
	return quotaInputs{nodeClaim: e.Object, node: e.Derived.Linked.Node, requirements: e.Derived.Linked.Requirements}
}

// view is the NodeClaim's view as Quota.Selects reads it: ViewOfNodeClaim's, without the usage and the daemon overhead
// it doesn't read.
func (q quotaInputs) view() nodeclaim.NodeView {
	return nodeclaim.ViewOfLinked(q.nodeClaim, q.node, q.requirements)
}

// nodeUsage is a Node's contribution to a quota's Used: its capacity and one resources.Node.
func nodeUsage(_ string, e node.Entry) nodeclaim.LimitUsage {
	return nodeclaim.LimitUsageOf(e.Object.Status.Capacity)
}

var (
	// byEnforced indexes the quotas by their enforced quota, so that a change of one re-checks the quotaSelectors.
	byEnforced = state.IndexOn(func(_ string, e Entry) []*Quota {
		return lo.Ternary(e.Derived.Enforced != nil, []*Quota{e.Derived.Enforced}, nil)
	})
	// byLabels is the quotas' label index, through which a quotaSelector resolves every quota, post-filtered by
	// whether its enforced quota selects the node.
	byLabels = state.LabelIndexOn[string, *autoscalingv1beta1.CapacityQuota, Derived, struct{}]()
	// enforced derives each quota's Enforced from its own spec.
	enforced = state.SelfDeriverOf(func(_ string, e Entry) state.Object[*autoscalingv1beta1.CapacityQuota] {
		return state.Object[*autoscalingv1beta1.CapacityQuota]{Object: e.Object}
	}, ownQuota, enforcedQuota, Fields.Enforced)
)

// New returns the CapacityQuotas' entries, derived from the NodeClaim and Node stores, and the Writers of their permit
// field. Its CapacityQuota store follows
// from, the newest version of each CapacityQuota: State.RegisterHydrators starts it only with the CapacityQuota feature gate.
//
// The store holds each CapacityQuota's entry, by name, and the permits against them. A Deriver from the
// CapacityQuota store onto itself derives each entry's Enforced quota from its spec. A Deriver from the NodeClaim
// store and one from the Node store count each source against every quota whose enforced selector selects it, into
// Used, keyed by a quotaSelector, and the NodeClaims' Deriver replaces the permits for NodeClaims about to be created, against
// every quota each may match at once. A change of an enforced
// quota, a quota appearing, or going, re-checks every source against that quota in the commit that writes it, so no
// reader sees a quota enforced without what it selects counted.
//
//statelint:builder
func New(g *state.Gate, clk clock.Clock, from *overlay.Source, nodeClaims nodeclaim.Reader, nodes node.Reader) (*Store, Writers) {
	w := Writers{Used: state.IssuerOf(Fields.Used, state.OnExpire(permits.CountExpiry(metrics.CapacityQuotaPermitStore)))}
	// The NodeClaims' Deriver of Used is the first, so it's the one Used's permits are for.
	inputs := state.SubsetOf(nodeClaims, quotaInputsOf)
	quotas := state.NewObjectStore[string, *autoscalingv1beta1.CapacityQuota, Derived, struct{}](from, g, state.WithClock(clk),
		state.WithIndex(byEnforced), state.WithIndex(byLabels),
		state.WithDeriver(state.DeriverOf(inputs, nodeClaimQuotas, nodeClaimQuotaUsage, Fields.Used)),
		state.WithDeriver(state.DeriverOf(nodes, nodeQuotas, nodeUsage, Fields.Used)),
		state.WithDeriver(state.DeriverOf(inputs, nodeClaimQuotas, nodeClaimQuotaCounted, Fields.Counted)),
		state.WithDeriver(state.DeriverOf(nodes, nodeQuotas, nodeUsage, Fields.Counted)),
		state.WithDeriver(enforced), state.WithIssuer(w.Used))
	return quotas, w
}

// Writers are the writers of the CapacityQuotas' permit field, its one writer, which New attaches to the store it
// builds and cluster.State hands to the provisioner.
type Writers struct {
	// Used issues the permits against the CapacityQuotas' limits (Usage).
	Used *state.Issuer[string, string, *autoscalingv1beta1.CapacityQuota, Derived, struct{}, nodeclaim.LimitUsage]
}

// nodeClaimQuotas are the quotas a NodeClaim counts against: those whose enforced selector selects its node. One that's
// deleting keeps them, contributing nothing, so that its permits stay keyed until it goes (nodeClaimQuotaUsage).
func nodeClaimQuotas(_ string, q quotaInputs) state.GenericSelector[string] {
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

func (q quotaFilter) Reads() []any { return enforcedReads }

// enforcedReads are every quotaFilter's Reads, shared, never changed: the index of each quota's enforced quota.
var enforcedReads = []any{byEnforced}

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
func Quotas(capacityQuotas Reader) []*Quota {
	var quotas []*Quota
	for _, e := range capacityQuotas.List() {
		if q := e.Derived.Enforced; q != nil {
			quotas = append(quotas, q)
		}
	}
	slices.SortFunc(quotas, func(a, b *Quota) int { return strings.Compare(a.Name, b.Name) })
	return quotas
}

// Refusal is why RequestPermit refused: the quota's limits, or, with NotSynced, a quota that was enforced as
// RequestPermit chose it and isn't as it admits, such as one whose spec changed to an invalid selector. A caller retries a refusal
// that isn't synced, rather than treating it as a limit the NodeClaim doesn't fit.
type Refusal struct {
	// Quota is the name of the quota that refused.
	Quota string
	// NotSynced is whether the quota wasn't enforced as RequestPermit admitted.
	NotSynced bool
}

func (r *Refusal) Error() string {
	if r.NotSynced {
		return fmt.Sprintf("capacityquota %s isn't synced", r.Quota)
	}
	return fmt.Sprintf("capacityquota %s refused", r.Quota)
}

// Usage is the handle of the permits against the CapacityQuotas' Used for NodeClaims about to be created, for the
// provisioner, its one writer.
type Usage struct {
	clock  clock.Clock
	quotas Reader
	used   *state.Issuer[string, string, *autoscalingv1beta1.CapacityQuota, Derived, struct{}, nodeclaim.LimitUsage]
	// launchTimeout is the NodeClaim lifecycle's launch timeout, read at each use, which a permit lasts.
	launchTimeout func() time.Duration
}

// NewUsage returns the handle of the permits against the CapacityQuotas' Used, read from quotas and issued through
// used, Writers.Used, each until launchTimeout, the NodeClaim lifecycle's launch timeout, read at each use, from now on
// clk.
func NewUsage(clk clock.Clock, quotas Reader, used *state.Issuer[string, string, *autoscalingv1beta1.CapacityQuota, Derived, struct{}, nodeclaim.LimitUsage],
	launchTimeout func() time.Duration) *Usage {
	return &Usage{clock: clk, quotas: quotas, used: used, launchTimeout: launchTimeout}
}

// RequestPermit requests a permit of value, the most a NodeClaim could launch with and one resources.Node, as the contribution of the
// NodeClaim nodeClaimName, which a caller is about to create, to the Used of every enforced quota a NodeClaim launched
// with any of requirements may match, all or none, under the quota store's lock, without a quota's Used exceeding a
// limit, and returns the permit, nil if no quota may match. A refusal issues nothing, and names the first quota, in name
// order, that refused: a NotSynced one for a quota that isn't enforced as it admits. Once the
// NodeClaim counts its launched capacity, its own contribution replaces the permit in the commit that counts it. Until then the permit follows the
// NodeClaim's quotaSelector once the NodeClaim exists, as every selector Deriver's permit follows its source's selector.
// replacing names NodeClaims that count now and stop counting before the new one launches, such as the candidates a
// disruption command replaces, so what they count is credited. The caller Surrenders the permit if the create definitely
// failed, and otherwise leaves it to the launch timeout, or to Hold once it's created.
func (s *Usage) RequestPermit(nodeClaimName string, requirements []scheduling.Requirements, value corev1.ResourceList, replacing []string) (*state.Permit, *Refusal) {
	names := s.mayMatch(requirements)
	if len(names) == 0 {
		return nil, nil
	}
	synced := true
	permit, refusedBy, ok := s.used.Issue(nodeClaimName, names,
		func(nodeclaim.LimitUsage, bool) nodeclaim.LimitUsage { return nodeclaim.LimitUsage{Resources: value} },
		replacing, func(_ string, e Entry) bool {
			// The store's lock is held, so Enforced is the quota the entry enforces now, counting what it selects.
			if e.Derived.Enforced == nil {
				synced = false
				return false
			}
			return permits.WithinLimits(e.Derived.Enforced.Limits, e.Derived.Used.Resources)
		}, state.Until(s.clock.Now().Add(s.launchTimeout())))
	if !ok {
		// A refused Issue's permit is nil.
		return permit, &Refusal{Quota: refusedBy, NotSynced: !synced}
	}
	return permit, nil
}

// Hold issues a permit of value as the contribution of the NodeClaim nodeClaimName, which exists and hasn't launched,
// to the Used of every enforced quota a NodeClaim launched with any of requirements may match, until until, the moment
// the NodeClaim lifecycle gives up on its launch, without the limits' admit: the NodeClaim exists, so it counts, within
// the limits or not. It replaces the NodeClaim's permit, if it had one, and issues nothing for a NodeClaim that counts
// its launched capacity already. The permit follows the NodeClaim's quotaSelector, as RequestPermit's does. It returns
// the permit, which a caller leaves to its deadline.
func (s *Usage) Hold(nodeClaimName string, requirements []scheduling.Requirements, value corev1.ResourceList, until time.Time) *state.Permit {
	permit, _, _ := s.used.Issue(nodeClaimName, s.mayMatch(requirements),
		func(nodeclaim.LimitUsage, bool) nodeclaim.LimitUsage { return nodeclaim.LimitUsage{Resources: value} },
		nil, func(string, Entry) bool { return true }, state.Until(until))
	return permit
}

// mayMatch returns the names of the enforced quotas, in name order, a NodeClaim launched with any of requirements may
// match.
func (s *Usage) mayMatch(requirements []scheduling.Requirements) []string {
	var names []string
	for _, q := range Quotas(s.quotas) {
		if q.MayMatchAny(requirements) {
			names = append(names, q.Name)
		}
	}
	return names
}

// Permitted returns what counts against the quota name beyond what its NodeClaims and Nodes count by their
// status.capacity: its Used less its Counted, which is the most each NodeClaim permitted, or in flight, could launch
// with, less the resources.Node one that exists counts already. It drops the resources no permit counts. It reads both
// from one entry, so they agree.
func Permitted(quotas Reader, name string) corev1.ResourceList {
	e, _ := quotas.Get(name)
	return permits.Beyond(e.Derived.Used.Resources, e.Derived.Counted.Resources)
}
