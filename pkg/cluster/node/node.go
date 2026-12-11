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
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/cluster/volumeattachment"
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
	// VolumeAttachments is how many VolumeAttachments attach to the Node, contributed by the VolumeAttachment store
	// keyed by spec.nodeName, so that a deleting Node's termination, which waits for them to detach, wakes as each goes.
	VolumeAttachments int
}

// CSIDrivers are the drivers of a Node's CSINode.
type CSIDrivers []storagev1.CSINodeDriver

// Equal compares the drivers semantically, so that a CSINode's change that leaves its drivers as they were writes
// nothing.
func (d CSIDrivers) Equal(o CSIDrivers) bool { return equality.Semantic.DeepEqual(d, o) }

// ObjectSubset is the Subset of each Node's entry that is the Node.
type ObjectSubset = state.Subset[string, *corev1.Node, Derived, state.Object[*corev1.Node]]

// objectOf is the object subset of a Node's entry, for an index that reads the Node alone, so that a write of the
// Node's Derived, such as a pod's change of its Usage, indexes nothing.
func objectOf(_ string, e Entry) Object { return Object{Object: e.Object} }

// unmanaged is an unmanaged Node's values in byUnmanaged, shared, never changed.
var unmanaged = []bool{true}

var (
	// byUnmanaged indexes the unmanaged Nodes under true.
	byUnmanaged = state.IndexOnSubset(objectOf, func(_ string, o Object) []bool {
		if !Unmanaged(o.Object) {
			return nil
		}
		return unmanaged
	})
	// ByProviderID indexes every Node by its providerID, for code that matches a NodeClaim to its Nodes by providerID,
	// as nodeclaimutils.NodeForNodeClaim does, rather than through the owner reference its entry's Linked follows, so
	// that it sees a Node before registration links it, and every Node with the providerID, not one.
	ByProviderID = state.IndexOnSubset(objectOf, func(_ string, o Object) []string {
		if o.Object.Spec.ProviderID == "" {
			return nil
		}
		return []string{o.Object.Spec.ProviderID}
	})
)

// New returns the Node store, which follows from, the newest version of each Node, with the fields derived about each:
// its Requirements, from its labels; its CSIDrivers, from csiNodes; its DaemonOverhead, from daemonSets; its
// VolumeAttachments, from volumeAttachments; its Usage, from pods, reading the options ctx carries, which decide a pod's disruption cost; and, with a matcher, its
// RepairPolicyMatches. opts are the indexes a pkg/cluster builder whose index is on the Nodes adds, such as the
// unhealthy Nodes of a controller's node health counts. A Node is cluster-scoped, so its name is its key.
//
// The store is the Nodes, by name: an object store of every Node. It's the source of each NodeClaim entry's Derived, and
// only the scheduler, the metrics and the controllers keyed by Node read it. A managed Node is read through its
// NodeClaim's entry, which carries it; an unmanaged Node has no owning NodeClaim and no karpenter.sh/nodepool label, and
// is read from this store, through UnmanagedNodes. A controller that matches a NodeClaim to its Nodes by providerID,
// and so needs every Node with it, linked or not, reads them through ByProviderID.
func New(ctx context.Context, g *state.Gate, from *overlay.Source, pods pod.Reader, csiNodes csinode.Reader, daemonSets daemonset.Reader,
	volumeAttachments volumeattachment.Reader, matcher *repair.PolicyMatcher, opts ...state.StoreOption) *Store {
	options := []state.StoreOption{state.WithGate(g),
		state.WithIndex(byUnmanaged), state.WithIndex(ByProviderID), state.WithIndex(byLabels), state.WithIndex(byTaints),
		state.WithDerived(requirements),
	}
	if matcher != nil {
		options = append(options, state.WithDerived(repairMatchesOfPolicies(matcher)))
	}
	options = append(options, state.WithDerived(csiDrivers(csiNodes)), state.WithDerived(daemonOverhead(daemonSets)),
		state.WithDerived(attachments(volumeAttachments)), state.WithDerived(podUsage(ctx, pods)))
	return state.NewObjectStore[string, *corev1.Node, Derived](from, append(options, opts...)...)
}

// UnmanagedNodes returns the entries of the unmanaged Nodes (Unmanaged), those with neither a NodeClaim owner reference nor the
// karpenter.sh/nodepool label, that opts select, as List does. A registering Node, labeled and without its owner
// reference yet, isn't one: its NodeClaim's entry, in flight, already counts it, so the node counts once.
func UnmanagedNodes(nodes Reader, opts ...client.ListOption) iter.Seq2[string, Entry] {
	return func(yield func(string, Entry) bool) {
		for name, e := range byUnmanaged.List(nodes, true, opts...) {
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
	Fields.Requirements)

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
		Fields.RepairPolicyMatches)
}

// csiDrivers carries each CSINode's drivers to its Node's entry: one contributor per key, the CSINode of the Node's
// name.
func csiDrivers(csiNodes csinode.Reader) *state.DerivedField[string, string, *corev1.Node, Derived, state.Value[CSIDrivers]] {
	return state.DerivedFieldOf[string, *corev1.Node](state.ObjectSubset(csiNodes),
		func(name string, _ state.Object[*storagev1.CSINode]) string { return name },
		func(_ string, t state.Object[*storagev1.CSINode]) state.Value[CSIDrivers] {
			return state.Value[CSIDrivers]{V: t.Object.Spec.Drivers}
		},
		Fields.CSIDrivers)
}

// attachments counts each VolumeAttachment onto the entry of the Node it attaches to, spec.nodeName.
func attachments(volumeAttachments volumeattachment.Reader) *state.DerivedField[string, string, *corev1.Node, Derived, state.Count] {
	return state.DerivedFieldOf[string, *corev1.Node](state.ObjectSubset(volumeAttachments),
		func(_ string, t state.Object[*storagev1.VolumeAttachment]) string { return t.Object.Spec.NodeName },
		func(string, state.Object[*storagev1.VolumeAttachment]) state.Count { return 1 },
		Fields.VolumeAttachments)
}

// podUsage carries the usage of the pods bound to each Node to its entry, reading only each pod's pod.UsageInputs: the
// pod, and the drivers of the PVCs it mounts, which are on its Volumes (pod.Derived.Volumes), so that a PVC's change
// recomputes the pods that mount it one hop later. ctx carries the options that decide a pod's disruption cost.
func podUsage(ctx context.Context, pods pod.Reader) *state.DerivedField[types.NamespacedName, string, *corev1.Node, Derived, podContribution] {
	return state.DerivedFieldOf[string, *corev1.Node](pod.UsageInputsSubset.In(pods), podNodeKey, podContributionOf(ctx),
		Fields.Usage)
}

// RepairSource is the Node store narrowed to RepairMatches. It enqueues every Node it holds, by name, then each managed
// one whose count of matches changes.
func RepairSource(nodes Reader) source.SyncingSource { return nodes.Source(RepairMatches.In(nodes)) }

// RepairMatches is how many repair policies each managed Node's conditions match, which disruption's repair reads from
// the Node's entry by following its NodeClaim's link, and 0 for an unmanaged Node. Its In is its Subset of a Node store.
var RepairMatches = state.SubsetSpec[string, *corev1.Node, Derived, repairMatches]{Of: repairMatchesOf}

// repairMatches is how many repair policies a managed Node's conditions match.
type repairMatches int

func (r repairMatches) Equal(o repairMatches) bool { return r == o }

func repairMatchesOf(_ string, e Entry) repairMatches {
	return repairMatches(lo.Ternary(OwnerNodeClaim(e.Object) == "", 0, len(e.Derived.RepairPolicyMatches)))
}

// ForPodsWithAntiAffinity calls fn with each pod with required anti-affinity terms bound to a tracked Node, and the
// Node, until fn returns false. A pod may not be up to date with respect to its status, but its anti-affinity terms
// can't change. The pods and Nodes are the stores': fn reads them.
func ForPodsWithAntiAffinity(nodes Reader, fn func(p *corev1.Pod, n *corev1.Node) bool) {
	for _, e := range nodes.List(client.UnsafeDisableDeepCopy) {
		if e.Derived.Usage.AntiAffinityPods.Len() == 0 || !Tracked(e.Object) {
			continue
		}
		for _, pod := range e.Derived.Usage.AntiAffinityPods.All() {
			if !fn(pod, e.Object) {
				return
			}
		}
	}
}
