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

// Package node holds the Node store: each Node with the usage of the pods bound to it and its CSINode's drivers, and
// the repair policies its conditions match. See operatorpkg's state/AGENTS.md.
package node

import (
	"context"
	"iter"
	"maps"
	"strings"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/csinode"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/internal/bound"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/scheduling"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about a Node from other stores, and from its own conditions. It has no NodeClaim:
// from a Node to its NodeClaim, follow the Node's owner reference (OwnerNodeClaim) and Get the NodeClaim.
//
// +state:derived:store=Node,key=string,object=*corev1.Node
type Derived struct {
	// Usage is what the pods bound to the Node use of it, contributed by the pod store keyed by spec.nodeName. Pods
	// bound before cluster state sees the Node wait on its key, so they count once it does.
	Usage Usage
	// CSIDrivers are the drivers of the Node's CSINode, contributed by the CSINode store, which limit the volumes the
	// Node attaches.
	CSIDrivers CSIDrivers // bounded: CSI drivers per node
	// RepairPolicyMatches are the repair policies the Node's conditions match, regardless of toleration, while cluster
	// state tracks it, contributed by the Node store itself when node repair is enabled.
	RepairPolicyMatches []repair.Match // bounded: repair policies
	// Requirements are the Node's labels as requirements, each In its one value, contributed by the Node store itself
	// from the Node's object, so they're recomputed only when the Node changes, never as pods bind to it. A reader
	// reads them through NodeView.Requirements, and clones them to change them.
	Requirements scheduling.SharedRequirements
	// DaemonOverhead is what the DaemonSets that schedule to the Node, by its own labels and taints, request of it,
	// contributed by each DaemonSet whose selector resolves to the Node, so it moves when the Node's labels or taints
	// change, in the Node's own write, or a DaemonSet that schedules to it is added, removed or changes its Template,
	// never as pods bind to the Node. It's a new value on each change, never changed once stored, and nil while no
	// DaemonSet schedules to the Node.
	DaemonOverhead *DaemonOverhead
}

// CSIDrivers are the drivers of a Node's CSINode.
type CSIDrivers []storagev1.CSINodeDriver

// Equal compares the drivers semantically, so that a CSINode's change that leaves its drivers as they were writes
// nothing.
func (d CSIDrivers) Equal(o CSIDrivers) bool { return equality.Semantic.DeepEqual(d, o) }

// Index is an index of the Nodes by values of type V bound to the Node store, such as State.NodesByProviderID.
type Index[V comparable] = bound.Index[string, *corev1.Node, Derived, V]

// Store is the Nodes, by name: an object store of every Node. It's the source of each NodeClaim entry's Derived, and
// only the scheduler, the metrics and the controllers keyed by Node read it. A managed Node is read through its
// NodeClaim's entry, which carries it; an unmanaged Node has no owning NodeClaim and no karpenter.sh/nodepool label, and
// is read from this store, through Unmanaged. A controller that matches a NodeClaim to its Nodes by providerID, and so
// needs every Node with it, linked or not, reads them through ByProviderID.
type Store struct {
	Reader
	store *objectStore
	// byProviderID is ByProviderID, bound to the store.
	byProviderID *Index[string]
	// objects and repairMatches are Objects and RepairMatches.
	objects       *ObjectSubset
	repairMatches *state.Subset[string, *corev1.Node, Derived, repairMatches]
}

// ObjectSubset is the Subset of each Node's entry that is the Node.
type ObjectSubset = state.Subset[string, *corev1.Node, Derived, state.Object[*corev1.Node]]

// Objects is the Subset of each Node's entry that is the Node, for a reader of the Node alone.
func (n *Store) Objects() *ObjectSubset { return n.objects }

var (
	// byUnmanaged indexes the unmanaged Nodes under true.
	byUnmanaged = state.IndexOn(func(_ string, e Entry) []bool {
		return lo.Ternary(Unmanaged(e.Object), []bool{true}, nil)
	})
	// ByProviderID indexes every Node by its providerID, for code that matches a NodeClaim to its Nodes by providerID,
	// as nodeclaimutils.NodeForNodeClaim does, rather than through the owner reference its entry's Linked follows, so
	// that it sees a Node before registration links it, and every Node with the providerID, not one.
	ByProviderID = state.IndexOn(func(_ string, e Entry) []string {
		return lo.Ternary(e.Object.Spec.ProviderID != "", []string{e.Object.Spec.ProviderID}, nil)
	})
)

// New returns the Node store, which follows from, the newest version of each Node, with the fields derived about each:
// its Requirements, from its labels; its CSIDrivers, from csiNodes; its DaemonOverhead, from daemonSets; its Usage, from
// pods, reading the options ctx carries, which decide a pod's disruption cost; and, with a matcher, its
// RepairPolicyMatches. opts are the indexes a pkg/cluster builder whose index is on the Nodes adds, such as the
// unhealthy Nodes of a controller's node health counts. A Node is cluster-scoped, so its name is its key.
func New(ctx context.Context, from *overlay.Source, pods *pod.Store, csiNodes *csinode.Store, daemonSets *daemonset.Store,
	matcher *repair.PolicyMatcher, opts ...state.StoreOption) *Store {
	options := []state.StoreOption{
		state.WithIndex(byUnmanaged), state.WithIndex(ByProviderID), state.WithIndex(byLabels), state.WithIndex(byTaints),
		state.WithDerived(requirements),
	}
	if matcher != nil {
		options = append(options, state.WithDerived(repairMatchesOfPolicies(matcher)))
	}
	options = append(options, state.WithDerived(csiDrivers(csiNodes)), state.WithDerived(daemonOverhead(daemonSets)),
		state.WithDerived(podUsage(ctx, pods)))
	store := state.NewObjectStore[string, *corev1.Node, Derived](from, append(options, opts...)...)
	return &Store{
		Reader:        store.Reader,
		store:         store,
		byProviderID:  bound.New(ByProviderID, store.Reader),
		objects:       state.ObjectSubset(store.Reader),
		repairMatches: state.SubsetOf(store.Reader, repairMatchesOf),
	}
}

// ByProviderID is ByProviderID bound to the store.
func (n *Store) ByProviderID() *Index[string] { return n.byProviderID }

// Unmanaged returns the entries of the unmanaged Nodes, those with neither a NodeClaim owner reference nor the
// karpenter.sh/nodepool label, that opts select, as List does. A registering Node, labeled and without its owner
// reference yet, isn't one: its NodeClaim's entry, in flight, already counts it, so the node counts once.
func (n *Store) Unmanaged(opts ...client.ListOption) iter.Seq2[string, Entry] {
	return func(yield func(string, Entry) bool) {
		for name, e := range byUnmanaged.List(n.Reader, true, opts...) {
			// An entry that changed since the index read its keys may have become managed.
			if Unmanaged(e.Object) && !yield(name, e) {
				return
			}
		}
	}
}

// Tracked returns whether cluster state reads a Node: an unmanaged Node always, and a managed one (with the NodePool
// label) once it has a providerID and either its instance type label or has initialized, so that a Node that's
// registering isn't read before its labels propagate. An untracked Node links to no NodeClaim.
func Tracked(node *corev1.Node) bool {
	if node.Labels[v1.NodePoolLabelKey] == "" {
		return true
	}
	return node.Spec.ProviderID != "" && (node.Labels[corev1.LabelInstanceTypeStable] != "" || node.Labels[v1.NodeInitializedLabelKey] != "")
}

// OwnerNodeClaim returns the name of the NodeClaim in the Node's owner references, which registration sets
// (nodeclaimutils.UpdateNodeOwnerReferences), or "" for none. It's the one way from a Node to its NodeClaim: Get the
// Node, then the NodeClaim this names.
func OwnerNodeClaim(node *corev1.Node) string {
	owner, _ := OwnerReference(node)
	return owner.Name
}

// OwnerReference returns the NodeClaim owner reference in the Node's owner references, and whether it has one.
func OwnerReference(node *corev1.Node) (metav1.OwnerReference, bool) {
	for _, o := range node.OwnerReferences {
		if o.Kind == "NodeClaim" && strings.HasPrefix(o.APIVersion, apis.Group+"/") {
			return o, true
		}
	}
	return metav1.OwnerReference{}, false
}

// Unmanaged returns whether a Node is unmanaged: it has neither a NodeClaim owner reference nor the NodePool label. A
// Node with the label and no owner reference is registering: its NodeClaim's entry already represents it.
func Unmanaged(node *corev1.Node) bool {
	return OwnerNodeClaim(node) == "" && node.Labels[v1.NodePoolLabelKey] == ""
}

// requirements keeps each Node's Requirements from its labels, onto its own entry: one contributor per key, the Node
// itself.
var requirements = state.DeriveFromSelf(labelsOf,
	func(name string, _ labels) string { return name },
	func(_ string, t labels) state.Value[scheduling.SharedRequirements] {
		return state.Value[scheduling.SharedRequirements]{V: scheduling.Share(scheduling.NewLabelRequirements(t.labels))}
	},
	func(f *Derived) *scheduling.SharedRequirements { return &f.Requirements })

// labels is the subset of a Node its Requirements read: its labels, so a change of the Node that leaves them as they
// were, such as its status on each heartbeat, builds no requirements.
type labels struct {
	// labels are the Node's, the store's own, read-only.
	labels map[string]string
}

func labelsOf(_ string, e Entry) labels { return labels{labels: e.Object.Labels} }

// Equal compares the labels, which costs less than building the requirements of them.
func (l labels) Equal(o labels) bool { return maps.Equal(l.labels, o.labels) }

// repairMatchesOfPolicies matches each tracked Node against the repair policies as it changes, onto its own entry's
// RepairPolicyMatches: one contributor per key, the Node itself. Matching only runs for a Node with a condition a
// policy covers.
func repairMatchesOfPolicies(matcher *repair.PolicyMatcher) *state.DerivedField[string, string, *corev1.Node, Derived, state.Value[[]repair.Match]] {
	return state.DeriveFromSelf(func(_ string, e Entry) state.Object[*corev1.Node] {
		return state.Object[*corev1.Node]{Object: e.Object}
	},
		func(name string, o state.Object[*corev1.Node]) string {
			if !Tracked(o.Object) || !matcher.MatchesAny(o.Object) {
				return ""
			}
			return name
		},
		func(_ string, t state.Object[*corev1.Node]) state.Value[[]repair.Match] {
			return state.Value[[]repair.Match]{V: matcher.Match(t.Object)}
		},
		func(f *Derived) *[]repair.Match { return &f.RepairPolicyMatches })
}

// csiDrivers carries each CSINode's drivers to its Node's entry: one contributor per key, the CSINode of the Node's
// name.
func csiDrivers(csiNodes *csinode.Store) *state.DerivedField[string, string, *corev1.Node, Derived, state.Value[CSIDrivers]] {
	return state.DerivedFieldOf[string, *corev1.Node](state.ObjectSubset(csiNodes.Reader),
		func(name string, _ state.Object[*storagev1.CSINode]) string { return name },
		func(_ string, t state.Object[*storagev1.CSINode]) state.Value[CSIDrivers] {
			return state.Value[CSIDrivers]{V: t.Object.Spec.Drivers}
		},
		func(f *Derived) *CSIDrivers { return &f.CSIDrivers })
}

// podUsage carries the usage of the pods bound to each Node to its entry, reading only each pod's subset of
// podUsageInputs: the drivers of the PVCs a pod mounts are on its Volumes (pod.Derived.Volumes), so that a PVC's change
// recomputes the pods that mount it one hop later. ctx carries the options that decide a pod's disruption cost.
func podUsage(ctx context.Context, pods *pod.Store) *state.DerivedField[types.NamespacedName, string, *corev1.Node, Derived, podContribution] {
	contribution := podContributionOf(ctx)
	return state.DerivedFieldOf[string, *corev1.Node](state.SubsetOf(pods.Reader, podUsageInputsOf),
		func(key types.NamespacedName, t podUsageInputs) string { return podNodeKey(key, t.entry) },
		func(key types.NamespacedName, t podUsageInputs) podContribution { return contribution(key, t.entry) },
		func(d *Derived) *Usage { return &d.Usage })
}

// podUsageInputs is the subset of a pod's entry its usage reads: the pod, by identity, and the drivers of the PVCs it
// mounts, so that a write of the pod's other Derived fields, such as what the pod metrics have seen of it, recomputes
// nothing.
type podUsageInputs struct{ entry pod.Entry }

// Equal reports whether the pod is the same object, mounting PVCs of the same drivers.
func (t podUsageInputs) Equal(o podUsageInputs) bool {
	return t.entry.Object == o.entry.Object && t.entry.Derived.Volumes.Equal(o.entry.Derived.Volumes, pvc.Driver.Equal)
}

func podUsageInputsOf(_ types.NamespacedName, e pod.Entry) podUsageInputs {
	return podUsageInputs{entry: e}
}

// Start follows the store's source once the manager's caches sync, as a manager runnable that State.Register adds.
func (n *Store) Start(ctx context.Context) error { return n.store.Start(ctx) }

// Close stops the store, and each DerivedField into it.
func (n *Store) Close() { n.store.Close() }

// RepairSource is the Node store narrowed to RepairMatches. It enqueues every Node it holds, by name, then each managed
// one whose count of matches changes.
func (n *Store) RepairSource() source.SyncingSource { return n.Source(n.repairMatches) }

// RepairMatches is the Subset of how many repair policies each managed Node's conditions match, which disruption's repair
// reads from the Node's entry by following its NodeClaim's link, and 0 for an unmanaged Node.
func (n *Store) RepairMatches() *state.Subset[string, *corev1.Node, Derived, repairMatches] {
	return n.repairMatches
}

// repairMatches is how many repair policies a managed Node's conditions match.
type repairMatches int

func (r repairMatches) Equal(o repairMatches) bool { return r == o }

func repairMatchesOf(_ string, e Entry) repairMatches {
	return repairMatches(lo.Ternary(OwnerNodeClaim(e.Object) == "", 0, len(e.Derived.RepairPolicyMatches)))
}

// ForPodsWithAntiAffinity calls fn with each pod with required anti-affinity terms bound to a tracked Node, and the
// Node, until fn returns false. A pod may not be up to date with respect to its status, but its anti-affinity terms
// can't change. The pods and Nodes are the stores': fn reads them.
func (n *Store) ForPodsWithAntiAffinity(fn func(p *corev1.Pod, n *corev1.Node) bool) {
	for _, e := range n.List(client.UnsafeDisableDeepCopy) {
		if len(e.Derived.Usage.AntiAffinityPods) == 0 || !Tracked(e.Object) {
			continue
		}
		for _, pod := range e.Derived.Usage.AntiAffinityPods {
			if !fn(pod, e.Object) {
				return
			}
		}
	}
}
