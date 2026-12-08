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

package cluster

import (
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// CapacityQuotaFields are the fields derived about each CapacityQuota, on its entry, by name.
type CapacityQuotaFields struct {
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
	Used corev1.ResourceList // bounded: resource names
	// Counted is what the NodeClaims and Nodes count by their status.capacity: Used without what's held or what an
	// in-flight NodeClaim could launch with. Used less Counted is what counts for NodeClaims that don't count their
	// launched capacity yet (QuotaHeld).
	Counted corev1.ResourceList // bounded: resource names
}

// CapacityQuotaEntry is a CapacityQuota's entry. Karpenter keeps no intent about a CapacityQuota.
type CapacityQuotaEntry = state.Entry[*autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, struct{}]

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
// write that leaves the spec as it is, such as a status patch, keeps the derived quota and sweeps nothing. Two nil
// quotas, of invalid selectors, are equal.
func (q *Quota) Equal(o *Quota) bool {
	if q == nil || o == nil {
		return q == o
	}
	return q.uid == o.uid && q.generation == o.generation
}

// Selects returns whether the quota selects the node: whether the node's requirements are compatible with the
// quota's selector, with a well known label they leave open taking any value while the node isn't complete, since a
// NodeClaim's requirements leave open a label such as its zone until it launches, and a custom label they don't
// define won't be on the node. A complete node's requirements are its labels, so a missing key is an absent label.
func (q *Quota) Selects(view NodeView) bool {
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
func enforcedQuota(_ string, m state.Mosaic[string, state.Object[*autoscalingv1beta1.CapacityQuota]]) state.Value[*Quota] {
	capacityQuota := m.Source().Object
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
func selects(q *Quota, view NodeView) bool { return q != nil && q.Selects(view) }

// nodeClaimQuotaUsage is a NodeClaim's contribution to a quota's Used: its launch capacity (launchCapacity) and one
// resources.Node. It covers what's held for the NodeClaim once it counts a capacity (resources.Resources.Covers), the
// largest it could launch with or its launched capacity; until then what's held, the most it could launch with,
// counts in its place, and a NodeClaim that goes before it counts one ends the hold.
func (i *InstanceTypes) nodeClaimQuotaUsage(name string, e NodeClaimEntry) resources.Resources {
	return quotaUsage(i.launchCapacity(name, e))
}

// nodeClaimCountedUsage is a NodeClaim's contribution to a quota's Counted: its status.capacity and one
// resources.Node.
func nodeClaimCountedUsage(_ string, e NodeClaimEntry) resources.Resources {
	return quotaUsage(e.Object.Status.Capacity)
}

// nodeQuotaUsage is a Node's contribution to a quota's Used: its capacity and one resources.Node.
func nodeQuotaUsage(_ string, e node.Entry) resources.Resources {
	return quotaUsage(e.Object.Status.Capacity)
}

func quotaUsage(capacity corev1.ResourceList) resources.Resources {
	return resources.Resources(lo.Assign(capacity, corev1.ResourceList{resources.Node: resource.MustParse("1")}))
}

// enforcedField, usedField and countedField are the fields of a quota's entry its Derives write.
func enforcedField(f *CapacityQuotaFields) **Quota             { return &f.Enforced }
func usedField(f *CapacityQuotaFields) *corev1.ResourceList    { return &f.Used }
func countedField(f *CapacityQuotaFields) *corev1.ResourceList { return &f.Counted }

// quotaSources are the Derives into the quota store that count what the enforced quota selects: the NodeClaims' and
// the unmanaged Nodes', into Used and into Counted.
const (
	nodeClaimSource = iota
	nodeSource
	countedNodeClaimSource
	countedNodeSource
	quotaSources
)

// sweptVersion is the latest generation of a CapacityQuota, by its UID, whose enforced quota a Derive has swept.
type sweptVersion struct {
	uid        types.UID
	generation int64
}

// CapacityQuotas holds each CapacityQuota's entry, by name, and what's held against them. A Derive from the
// CapacityQuota store onto itself derives each entry's Enforced quota from its spec. A Derive from the NodeClaim store
// and one from the Node store count each source against every quota whose enforced selector selects it, keyed by the
// set of those quotas, into Used, and the NodeClaims' holds what's reserved for NodeClaims about to be created, against
// every quota each may match at once; two more count the same into Counted, without holds. A change of an enforced
// quota, a quota appearing, or going, recomputes each source whose selection it changes, which each Derive finds with
// Affects by a scan of its sources.
type CapacityQuotas struct {
	state.Reader[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, struct{}]
	// quotas is the CapacityQuota object store, which follows the overlay once State.Register starts it with the
	// CapacityQuota feature gate, and which the Derives feed.
	quotas *state.Store[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, struct{}]
	// follows is whether State.Register starts the CapacityQuota store, which it does with the CapacityQuota feature
	// gate, read once as the state is built.
	follows bool
	// used is the NodeClaims' Derive of Used, which holds for NodeClaims about to be created.
	used *state.Derivation[string, string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, struct{}, resources.Resources]

	// mu guards applied.
	mu sync.Mutex
	// applied is, for each Derive that counts against the quotas, the latest generation of each quota it has swept:
	// recomputed every source whose selection the quota's change moved.
	applied [quotaSources]map[string]sweptVersion // bounded: CapacityQuotas
}

// newCapacityQuotas returns the CapacityQuotas' entries, derived from the NodeClaim and Node stores, and the instance
// types an in-flight NodeClaim could launch as. Its CapacityQuota store follows from, the newest version of each
// CapacityQuota, only with the CapacityQuota feature gate.
func newCapacityQuotas(follows bool, clk clock.Clock, from state.Newest, nodeClaims *NodeClaims, nodes *node.Store,
	instanceTypes *InstanceTypes) *CapacityQuotas {
	quotas := state.NewObjectStore[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, struct{}](from, state.WithClock(clk))
	s := &CapacityQuotas{Reader: quotas.Reader, quotas: quotas, follows: follows}
	for i := range s.applied {
		s.applied[i] = map[string]sweptVersion{}
	}
	nodeClaimViews := func(yield func(string, NodeView) bool) {
		for name, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
			if !nodeClaimDeleting(e.Object) && !yield(name, ViewOfNodeClaim(e)) {
				return
			}
		}
	}
	nodeViews := func(yield func(string, NodeView) bool) {
		for name, e := range nodes.Unmanaged(client.UnsafeDisableDeepCopy) {
			if !yield(name, ViewOfNode(e)) {
				return
			}
		}
	}
	// Used reads the instance types an in-flight NodeClaim could launch as, so that a publish of one recounts it.
	s.used = state.Derive(nodeClaims.Reader, quotas, s.nodeClaimQuotas, instanceTypes.nodeClaimQuotaUsage, usedField,
		state.Affects(quotas.Reader, s.affected(nodeClaimSource, nodeClaimViews)),
		state.Reads(instanceTypes.Reader, launchOptionsOf),
		state.OnExpire(intent.CountHoldExpiry(metrics.CapacityQuotaClaimStore)))
	state.Derive(nodes.Reader, quotas, s.nodeQuotas, nodeQuotaUsage, usedField,
		state.Affects(quotas.Reader, s.affected(nodeSource, nodeViews)))
	state.Derive(nodeClaims.Reader, quotas, s.nodeClaimQuotas, nodeClaimCountedUsage, countedField,
		state.Affects(quotas.Reader, s.affected(countedNodeClaimSource, nodeClaimViews)))
	state.Derive(nodes.Reader, quotas, s.nodeQuotas, nodeQuotaUsage, countedField,
		state.Affects(quotas.Reader, s.affected(countedNodeSource, nodeViews)))
	// The enforced quota is built last, after the Affects that sweep it follow the store: a store whose source synced
	// before New holds its CapacityQuotas already, and each one's derived quota is then a change those Affects see and
	// sweep. The CapacityQuota store reports synced once its source has, its sweep has applied every key, and with each
	// key this Derive, a subscriber of the store, has derived its quota and the Affects have swept it, all on the
	// goroutine that applied the key, so no quota the store holds once synced is unenforced.
	state.DeriveFrom(state.ObjectTile(quotas.Reader), quotas, ownQuota, enforcedQuota, enforcedField)
	return s
}

// nodeClaimQuotas are the quotas a NodeClaim counts against: those whose enforced selector selects its node, while it
// counts.
func (s *CapacityQuotas) nodeClaimQuotas(_ string, e NodeClaimEntry) []string {
	if nodeClaimDeleting(e.Object) {
		return nil
	}
	return s.selecting(ViewOfNodeClaim(e))
}

// nodeQuotas are the quotas a Node Karpenter doesn't manage counts against: those whose enforced selector selects it.
// A Node with a NodeClaim owner reference or a NodePool label counts through its NodeClaim (Unmanaged).
func (s *CapacityQuotas) nodeQuotas(_ string, e node.Entry) []string {
	if !node.Unmanaged(e.Object) {
		return nil
	}
	return s.selecting(ViewOfNode(e))
}

// selecting returns the names of the enforced quotas that select the node.
func (s *CapacityQuotas) selecting(view NodeView) []string {
	var names []string
	for name, e := range s.quotas.List(client.UnsafeDisableDeepCopy) {
		if selects(e.Derived.Enforced, view) {
			names = append(names, name)
		}
	}
	return names
}

// affected returns the source-th Derive's Affects: on a change of a quota's enforced quota, including a quota that
// appears or goes, the sources whose selection by it changed, found by a scan of sources, after which the Derive has
// swept the enforced quota's generation. A change that leaves the enforced quota as it was, such as one of its Used,
// affects nothing. A quota that goes forgets what was swept of it.
func (s *CapacityQuotas) affected(source int, sources iter.Seq2[string, NodeView]) func(string, CapacityQuotaEntry, CapacityQuotaEntry) iter.Seq[string] {
	return func(name string, old, new CapacityQuotaEntry) iter.Seq[string] {
		if new.Object == nil && old.Object != nil {
			s.forget(source, name, old.Object.UID)
		}
		before, after := old.Derived.Enforced, new.Derived.Enforced
		if before == after {
			return func(func(string) bool) {}
		}
		return func(yield func(string) bool) {
			for k, view := range sources {
				if selects(before, view) != selects(after, view) && !yield(k) {
					return
				}
			}
			if after != nil {
				s.recordSwept(source, after)
			}
		}
	}
}

// recordSwept records that the source-th Derive swept the enforced quota q, keeping the latest generation it swept of
// q's CapacityQuota. A sweep of another UID than the one recorded replaces it only while the store holds that UID, so
// a sweep of a CapacityQuota that was replaced, finishing late, never displaces its replacement's.
func (s *CapacityQuotas) recordSwept(source int, q *Quota) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.applied[source][q.Name]; ok && v.uid == q.uid {
		s.applied[source][q.Name] = sweptVersion{uid: q.uid, generation: max(v.generation, q.generation)}
		return
	}
	if e, ok := s.quotas.Get(q.Name, client.UnsafeDisableDeepCopy); ok && e.Object.UID == q.uid {
		s.applied[source][q.Name] = sweptVersion{uid: q.uid, generation: q.generation}
	}
}

// forget drops what the source-th Derive swept of the CapacityQuota named name with uid, which is gone.
func (s *CapacityQuotas) forget(source int, name string, uid types.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.applied[source][name].uid == uid {
		delete(s.applied[source], name)
	}
}

// swept returns whether every Derive has swept the enforced quota q: recomputed each source its change moved.
func (s *CapacityQuotas) swept(q *Quota) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, applied := range s.applied {
		if v, ok := applied[q.Name]; !ok || v.uid != q.uid || v.generation < q.generation {
			return false
		}
	}
	return true
}

// Quotas returns the quotas Karpenter enforces, sorted by name. They're shared; never modify one.
func (s *CapacityQuotas) Quotas() []*Quota {
	var quotas []*Quota
	for _, e := range s.quotas.List(client.UnsafeDisableDeepCopy) {
		if q := e.Derived.Enforced; q != nil {
			quotas = append(quotas, q)
		}
	}
	slices.SortFunc(quotas, func(a, b *Quota) int { return strings.Compare(a.Name, b.Name) })
	return quotas
}

// Synced returns whether the CapacityQuota store has applied its first List, which covers its Derives, the enforced
// quota of each CapacityQuota among them, and every enforced quota is swept: each Derive from the NodeClaim and Node
// stores recomputed every source its change moved. Each CapacityQuota the store held once synced has its quota derived
// before the store reports synced, so there's no window in which a CapacityQuota is held but not enforced.
func (s *CapacityQuotas) Synced() bool {
	if !s.quotas.Synced() {
		return false
	}
	return !slices.ContainsFunc(s.Quotas(), func(q *Quota) bool { return !s.swept(q) })
}

// QuotaRefusal is why Reserve refused: the quota's limits, or, with NotSynced, its enforced selector, which a Derive
// hasn't swept yet, so its fields don't count what it selects. A caller retries a refusal that isn't synced, rather
// than treating it as a limit the NodeClaim doesn't fit.
type QuotaRefusal struct {
	// Quota is the name of the quota that refused.
	Quota string
	// NotSynced is whether the quota's enforced selector wasn't swept yet.
	NotSynced bool
}

func (r *QuotaRefusal) Error() string {
	if r.NotSynced {
		return fmt.Sprintf("capacityquota %s isn't synced", r.Quota)
	}
	return fmt.Sprintf("capacityquota %s refused", r.Quota)
}

// Reserve holds value, the most a NodeClaim could launch with and one resources.Node, as the contribution of the
// NodeClaim nodeClaimName, which a caller is about to create, to the Used of every enforced quota a NodeClaim launched
// with any of requirements may match, all or none, under the quota store's lock, without a quota's Used exceeding a
// limit, and returns the hold, nil if no quota may match. A refusal holds nothing, and names the first quota, in name
// order, that refused: a NotSynced one for a quota whose enforced selector isn't swept, checked as it admits. Once the
// NodeClaim counts a capacity, the largest it could launch with or its launched capacity (launchCapacity), its own
// contribution replaces the hold in the commit that counts it.
// replacing names NodeClaims that count now and stop counting before the new one launches, such as the candidates a
// disruption command replaces, so what they count is credited. The caller Releases the hold if the create definitely
// failed, and otherwise leaves it to ReservationTTL.
func (s *CapacityQuotas) Reserve(nodeClaimName string, requirements []scheduling.Requirements, value corev1.ResourceList, replacing []string) (*state.Hold, *QuotaRefusal) {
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
		ReservationTTL, replacing, func(_ string, e CapacityQuotaEntry) bool {
			// The store's lock is held, so Enforced is the quota the entry enforces now.
			if e.Derived.Enforced == nil || !s.swept(e.Derived.Enforced) {
				synced = false
				return false
			}
			return withinLimits(e.Derived.Enforced.Limits, e.Derived.Used)
		})
	if !ok {
		// A refused Reserve's hold is nil.
		return hold, &QuotaRefusal{Quota: refusedBy, NotSynced: !synced}
	}
	return hold, nil
}

// QuotaHeld returns what counts against the quota beyond what its NodeClaims and Nodes count by their status.capacity:
// its Used less its Counted, which is the most each NodeClaim held for, or in flight, could launch with, less what the
// NodeClaim counts by its status.capacity.
// It drops the resources it holds none of.
func QuotaHeld(f CapacityQuotaFields) corev1.ResourceList {
	return heldBeyond(f.Used, f.Counted)
}
