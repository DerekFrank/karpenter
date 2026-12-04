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
	"sync/atomic"

	"github.com/go-logr/logr"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/source"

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
	// Used is what counts against the quota: for each NodeClaim the quota's enforced selector selects, its
	// status.capacity and one resources.Node, fed by the NodeClaim store; and for each Node without a NodePool label the
	// selector selects, its capacity and one resources.Node, fed by the Node store. A NodeClaim counts against each quota
	// it may be selected by (Quota.Selects): by its spec.requirements until its Node registers, and by its Node's labels
	// from then on, as one resources.Node until it has launched capacity. A NodeClaim stops counting once it has a
	// deletionTimestamp or its DisruptionReason condition is true, as it does in NodePoolFields.Usage.
	Used corev1.ResourceList // bounded: resource names
	// Reserved is what is held against the quota for NodeClaims a controller is creating and whose launched capacity
	// Used doesn't count yet: the most each could launch with, and one resources.Node, held by claims.
	Reserved corev1.ResourceList // bounded: resource names
}

// CapacityQuotaIntent is what the quota controller decided about a CapacityQuota: the quota it enforces.
type CapacityQuotaIntent struct {
	Enforced state.Intended[enforcement]
}

// enforcement is the version of a CapacityQuota the quota controller last enforced, including one that isn't
// enforced because it's invalid, and the quota it enforces from it, or nil for an invalid one.
type enforcement struct {
	applied quotaSpec
	quota   *Quota
}

// CapacityQuotaEntry is a CapacityQuota's entry.
type CapacityQuotaEntry = state.Entry[*autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent]

// quotaSpec is a CapacityQuota's identity and spec, to tell whether the enforced quota is built from the version the
// store holds.
type quotaSpec struct {
	exists bool
	uid    types.UID
	spec   autoscalingv1beta1.CapacityQuotaSpec
}

func specOf(capacityQuota *autoscalingv1beta1.CapacityQuota) quotaSpec {
	return quotaSpec{exists: true, uid: capacityQuota.UID, spec: capacityQuota.Spec}
}

func (q quotaSpec) Equal(o quotaSpec) bool {
	return q.exists == o.exists && q.uid == o.uid && equality.Semantic.DeepEqual(q.spec, o.spec)
}

// Quota is a CapacityQuota as Karpenter enforces it: its limits and selector, built once per enforced version and
// shared; never modify one.
type Quota struct {
	Name string
	// Limits are the quota's spec.limits.resources.
	Limits corev1.ResourceList

	// version orders the quotas the controller enforces: each enforcement builds a Quota with the next version.
	version uint64
	// requirements are the selector as node requirements.
	requirements scheduling.Requirements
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

// newQuota parses a CapacityQuota. An empty or missing selector selects every node.
func newQuota(capacityQuota *autoscalingv1beta1.CapacityQuota, version uint64) (*Quota, error) {
	q := &Quota{
		Name:         capacityQuota.Name,
		Limits:       corev1.ResourceList{},
		version:      version,
		requirements: scheduling.NewRequirements(),
	}
	for name, quantity := range capacityQuota.Spec.Limits.Resources {
		q.Limits[corev1.ResourceName(name)] = quantity
	}
	if s := capacityQuota.Spec.Selector; s != nil {
		if _, err := metav1.LabelSelectorAsSelector(s); err != nil {
			return nil, fmt.Errorf("parsing selector, %w", err)
		}
		for key, value := range s.MatchLabels {
			q.requirements.Add(scheduling.NewRequirement(key, corev1.NodeSelectorOpIn, value))
		}
		for _, e := range s.MatchExpressions {
			q.requirements.Add(scheduling.NewRequirement(e.Key, corev1.NodeSelectorOperator(e.Operator), e.Values...))
		}
	}
	return q, nil
}

// selects returns whether q, nil for a quota that isn't enforced, selects the node.
func selects(q *Quota, view NodeView) bool { return q != nil && q.Selects(view) }

// nodeClaimQuotaUsage is a NodeClaim's contribution to a quota's Used: its capacity and one resources.Node.
func nodeClaimQuotaUsage(_ string, e NodeClaimEntry) resources.Resources {
	return quotaUsage(e.Object.Status.Capacity)
}

// nodeQuotaUsage is a Node's contribution to a quota's Used: its capacity and one resources.Node.
func nodeQuotaUsage(_ string, e node.Entry) resources.Resources {
	return quotaUsage(e.Object.Status.Capacity)
}

func quotaUsage(capacity corev1.ResourceList) resources.Resources {
	return resources.Resources(lo.Assign(capacity, corev1.ResourceList{resources.Node: resource.MustParse("1")}))
}

// capacityCounted returns whether a NodeClaim's contribution to a quota's Used counts its launched capacity: a
// resource besides the resources.Node every contribution carries. A capacity of resources.Node alone, which no
// provider reports, reads as uncounted.
func capacityCounted(usage resources.Resources) bool {
	_, node := usage[resources.Node]
	return len(usage) > lo.Ternary(node, 1, 0)
}

// usedField and reservedField are the fields of a quota's entry its Derives and its claims write.
func usedField(f *CapacityQuotaFields) *corev1.ResourceList     { return &f.Used }
func reservedField(f *CapacityQuotaFields) *corev1.ResourceList { return &f.Reserved }

// quotaSources are the Derives into the quota store: the NodeClaims' and the unmanaged Nodes'.
const (
	nodeClaimSource = iota
	nodeSource
	quotaSources
)

// CapacityQuotas holds each CapacityQuota's entry, by name, and the reservations against them. One Derive from the
// NodeClaim store and one from the Node store count each source against every quota whose enforced selector selects
// it, keyed by the set of those quotas, and one Earmark set against the NodeClaims' Derive holds the reservations, so a
// NodeClaim that may match several quotas is reserved against them one at a time, in sorted name order. The enforced
// quota is the quota's intent, which the quota controller writes; a change of it, a quota appearing, or going,
// recomputes each source whose selection it changes, which each Derive finds with Affects by a scan of its sources.
type CapacityQuotas struct {
	state.Reader[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent]
	// quotas is the CapacityQuota object store, which follows the overlay once State.Register starts it with the
	// CapacityQuota feature gate, and which the Derives feed.
	quotas *state.Store[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent]
	// follows is whether State.Register starts the CapacityQuota store, which it does with the CapacityQuota feature
	// gate, read once as the state is built.
	follows bool
	// enforcement is the handle of the enforced quota, which State gives the quota controller.
	enforcement *QuotaEnforcement
	claims      *state.Earmark[string, string, CapacityQuotaFields, resources.Resources, resources.Resources]

	// versions numbers the enforcements, so that each quota's enforced version only grows.
	versions atomic.Uint64
	// mu guards applied.
	mu sync.Mutex
	// applied is, for each Derive, the latest enforced version of each quota it has swept: recomputed every source
	// whose selection the enforcement changed.
	applied [quotaSources]map[string]uint64 // bounded: CapacityQuotas
}

// newCapacityQuotas returns the CapacityQuotas' entries, derived from the NodeClaim and Node stores. Its CapacityQuota
// store follows from, the newest version of each CapacityQuota, and the quota controller enforces each quota it holds,
// both only with the CapacityQuota feature gate.
func newCapacityQuotas(follows bool, clk clock.Clock, from state.Newest, nodeClaims *NodeClaims, nodes *node.Store) *CapacityQuotas {
	quotas := state.NewObjectStore[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent](from, state.WithClock(clk))
	s := &CapacityQuotas{Reader: quotas.Reader, quotas: quotas, follows: follows}
	for i := range s.applied {
		s.applied[i] = map[string]uint64{}
	}
	derivation := state.Derive(nodeClaims.Reader, quotas, s.nodeClaimQuotas, nodeClaimQuotaUsage, usedField,
		state.Affects(quotas.Reader, s.affected(nodeClaimSource, func(yield func(string, NodeView) bool) {
			for name, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
				if !nodeClaimDeleting(e.Object) && !yield(name, ViewOfNodeClaim(e)) {
					return
				}
			}
		})))
	state.Derive(nodes.Reader, quotas, s.nodeQuotas, nodeQuotaUsage, usedField,
		state.Affects(quotas.Reader, s.affected(nodeSource, func(yield func(string, NodeView) bool) {
			for name, e := range nodes.Unmanaged(client.UnsafeDisableDeepCopy) {
				if !yield(name, ViewOfNode(e)) {
					return
				}
			}
		})))
	// A NodeClaim's Used counts what a reservation held for it once it counts the NodeClaim's launched capacity; one that
	// stops counting first releases it. Until then the reservation's resources.Node counts twice.
	s.claims = state.NewEarmark(derivation, reservedField, capacityCounted, ReservationTTL,
		intent.CountExpiry[string, resources.Resources](metrics.CapacityQuotaClaimStore))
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
		if selects(e.Intent.Enforced.Value.quota, view) {
			names = append(names, name)
		}
	}
	return names
}

// affected returns the Affects of the source-th Derive: on a change of a quota's enforced quota, including a quota that
// appears or goes, the sources whose selection by it changed, found by a scan of sources, after which the Derive has
// swept the enforced version. A change that leaves the enforced quota as it was, such as one of its Used, affects
// nothing.
func (s *CapacityQuotas) affected(source int, sources iter.Seq2[string, NodeView]) func(string, CapacityQuotaEntry, CapacityQuotaEntry) iter.Seq[string] {
	return func(name string, old, new CapacityQuotaEntry) iter.Seq[string] {
		before, after := old.Intent.Enforced.Value.quota, new.Intent.Enforced.Value.quota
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
				s.recordSwept(source, name, after.version)
			}
		}
	}
}

// recordSwept records that the source-th Derive swept quota name's enforced version, keeping the latest it swept.
func (s *CapacityQuotas) recordSwept(source int, name string, version uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied[source][name] = max(s.applied[source][name], version)
}

// swept returns whether every Derive has swept the enforced quota q: recomputed each source its enforcement moved.
func (s *CapacityQuotas) swept(q *Quota) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, applied := range s.applied {
		if applied[q.Name] < q.version {
			return false
		}
	}
	return true
}

// QuotaEnforcement is the handle of the enforced quota on CapacityQuotas, which the quota controller, its one writer,
// holds.
type QuotaEnforcement struct {
	s        *CapacityQuotas
	enforced *state.Intent[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent, enforcement]
	log      logr.Logger
}

func newQuotaEnforcement(s *CapacityQuotas, log logr.Logger) *QuotaEnforcement {
	s.enforcement = &QuotaEnforcement{
		s: s,
		enforced: intent.New(s.quotas, intent.CapacityQuotaResource, metrics.CapacityQuotaIntentStore, metrics.EnforcedIntentField,
			func(i *CapacityQuotaIntent) *state.Intended[enforcement] { return &i.Enforced }),
		log: log,
	}
	return s.enforcement
}

// Source is the CapacityQuota store as a source of the quota controller: it enqueues each CapacityQuota whose identity or
// spec changes.
func (h *QuotaEnforcement) Source() source.SyncingSource {
	return h.s.quotas.Source(func(_ string, e CapacityQuotaEntry) any { return specOf(e.Object) })
}

// Enforce makes the enforced quota of the CapacityQuota named name the one the store holds, from the store as it is
// now, rather than from a change, so that changes applied out of order still converge. A CapacityQuota whose selector
// is invalid is enforced as no quota. It records the quota with an Update of the CapacityQuota's entry, which conflicts
// if the CapacityQuota changed since the read it was built from, and returns the Conflict, or the NotFound of a
// CapacityQuota that went; a CapacityQuota that's gone took its enforced quota with it.
func (h *QuotaEnforcement) Enforce(name string) error {
	e, exists := h.s.quotas.Get(name)
	if !exists || e.Intent.Enforced.Value.applied.Equal(specOf(e.Object)) {
		return nil
	}
	q, err := newQuota(e.Object, h.s.versions.Add(1))
	if err != nil {
		h.log.Error(err, "not enforcing capacityquota", "CapacityQuota", klog.KObj(e.Object))
		q = nil
	}
	e.Intent.Enforced.Value = enforcement{applied: specOf(e.Object), quota: q}
	return h.enforced.Update(name, &e)
}

// Quotas returns the quotas Karpenter enforces, sorted by name. They're shared; never modify one.
func (s *CapacityQuotas) Quotas() []*Quota {
	var quotas []*Quota
	for _, e := range s.quotas.List(client.UnsafeDisableDeepCopy) {
		if q := e.Intent.Enforced.Value.quota; q != nil {
			quotas = append(quotas, q)
		}
	}
	slices.SortFunc(quotas, func(a, b *Quota) int { return strings.Compare(a.Name, b.Name) })
	return quotas
}

// Synced returns whether the CapacityQuota store has applied its first List, which covers its Derives from the
// NodeClaim and Node stores, and every enforced quota is swept: each Derive recomputed every source its enforcement
// moved. A CapacityQuota whose spec the quota controller hasn't enforced yet isn't a quota yet, and holds nothing.
func (s *CapacityQuotas) Synced() bool {
	if !s.quotas.Synced() {
		return false
	}
	return !slices.ContainsFunc(s.Quotas(), func(q *Quota) bool { return !s.swept(q) })
}

// QuotaReservation holds the most a NodeClaim could launch with, and one resources.Node, against one CapacityQuota it
// may match, until the quota's Used counts the NodeClaim's launched capacity. Bind it to the NodeClaim once created, or
// Release it if it won't be.
type QuotaReservation = *state.Claim[string, string, resources.Resources]

// QuotaReservations are the QuotaReservations one Reserve granted.
type QuotaReservations []QuotaReservation

// Release releases every reservation.
func (r QuotaReservations) Release() {
	for _, reservation := range r {
		reservation.Release()
	}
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

// Reserve holds value against every enforced quota a NodeClaim launched with any of requirements may match, for a
// NodeClaim a caller is about to create, without a quota's Used and Reserved exceeding a limit. It reserves the quotas
// one at a time in sorted name order and, if a quota refuses, releases what it reserved and returns the refusal: a
// NotSynced one for a quota whose enforced selector isn't swept, checked under the quota store's lock as it admits.
// replacing names NodeClaims that count now and stop counting before the new one launches, such as the candidates a
// disruption command replaces, so what they count is credited.
func (s *CapacityQuotas) Reserve(requirements []scheduling.Requirements, value corev1.ResourceList, replacing []string) (QuotaReservations, *QuotaRefusal) {
	var reservations QuotaReservations
	for _, q := range s.Quotas() {
		if !q.MayMatchAny(requirements) {
			continue
		}
		synced := true
		claims := s.claims.Reserve(q.Name, 1, resources.Resources(value), replacing, func(f CapacityQuotaFields) bool {
			// The store's lock is held, so the entry is as the last enforcement left it.
			e, ok := s.quotas.Get(q.Name, client.UnsafeDisableDeepCopy)
			if current := e.Intent.Enforced.Value.quota; !ok || current == nil || !s.swept(current) {
				synced = false
				return false
			}
			return withinLimits(e.Intent.Enforced.Value.quota.Limits, f.Used, f.Reserved)
		})
		if len(claims) == 0 {
			reservations.Release()
			return nil, &QuotaRefusal{Quota: q.Name, NotSynced: !synced}
		}
		reservations = append(reservations, claims[0])
	}
	return reservations, nil
}
