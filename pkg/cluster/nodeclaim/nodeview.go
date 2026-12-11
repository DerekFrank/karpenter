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

package nodeclaim

import (
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// NodeKey is a node's identity. Exactly one field is set: a managed node keys by its NodeClaim's name from the moment
// the NodeClaim is created, before it has a providerID or a Node, until its entry drops, so a Node arriving or leaving
// never changes the key; an unmanaged node keys by its Node's name. The providerID is never a key: it's missing before
// launch, and an index (NodeClaimsByProviderID).
type NodeKey struct {
	// NodeClaim is a managed node's NodeClaim's name.
	NodeClaim string
	// Node is an unmanaged node's Node's name, empty when NodeClaim is set.
	Node string
}

// String is the name the key holds.
func (k NodeKey) String() string { return lo.Ternary(k.NodeClaim != "", k.NodeClaim, k.Node) }

// NodeView is how a reader sees one node's facts: a managed node's NodeClaim and the Node its owner reference links, or
// a Node read from its own entry, with the usage of the pods bound to the Node. Make one with ViewOfNodeClaim or
// ViewOfNode. It's a value of three pointers to what the stores hold and the node's deletion mark, so it's cheap to
// pass, and it shares them: its NodeClaim, Node and usage are read-only. HostPortUsage and VolumeUsage return the view's
// own copies, which a scheduler adds simulated pods to.
type NodeView struct {
	nodeClaim *v1.NodeClaim
	node      *corev1.Node
	usage     *node.Usage
	// csiDrivers are the Node's CSINode's drivers, which limit the volumes it attaches, none without a Node.
	csiDrivers node.CSIDrivers

	// requirements are the Node's derived requirements, the zero SharedRequirements without a Node.
	requirements scheduling.SharedRequirements
	// daemonOverhead is the Node's derived daemon overhead, nil without a Node.
	daemonOverhead *node.DaemonOverhead
	// deleting is the NodeClaim entry's Derived.Deleting: whether the disruption queue holds the managed node marked
	// for deletion, or the self-DerivedField saw its NodeClaim deleted.
	deleting bool
	// relinking is whether the NodeClaim's entry links a Node the Node store no longer holds (ViewOfNodeClaim).
	relinking bool
}

// emptyUsage is the usage of a node without a Node: no pods.
var emptyUsage node.Usage

// ViewOfNodeClaim returns the view of a managed node: its NodeClaim, its deletion mark, the Node its entry links, and
// that Node's usage, CSI drivers and daemon overhead, read from the Node's entry in nodes now (LinkedNodeEntry), nil
// and empty while it's in flight or registering. The NodeClaim's entry and the Node's are two reads, from two commits:
// a Node the link names that the Node store no longer holds, gone or recreated under its name with another UID, is
// one the link hasn't caught up with, and the view reads as in flight and Relinking until it does. (A method on
// NodeClaimEntry would be the natural spelling, but Go defines no methods on an alias of another package's
// instantiated generic type.)
func ViewOfNodeClaim(e Entry, nodes node.Reader) NodeView {
	v := LinkedViewOfNodeClaim(e)
	v.usage = &emptyUsage
	if v.node == nil {
		return v
	}
	n, ok := LinkedNodeEntry(e, nodes)
	if !ok {
		v.node, v.requirements, v.relinking = nil, scheduling.SharedRequirements{}, true
		return v
	}
	v.usage, v.csiDrivers, v.daemonOverhead = &n.Derived.Usage, n.Derived.CSIDrivers, n.Derived.DaemonOverhead
	return v
}

// LinkedNodeEntry returns the entry of the Node the NodeClaim's entry links, read from nodes now, and whether it's
// still that Node: false while the NodeClaim is in flight, and while the link hasn't caught up with the Node store,
// whose Node of the name is gone or another UID's.
func LinkedNodeEntry(e Entry, nodes node.Reader) (node.Entry, bool) {
	linked := e.Derived.Linked.Node
	if linked == nil {
		return node.Entry{}, false
	}
	n, ok := nodes.Get(linked.Name, client.UnsafeDisableDeepCopy)
	if !ok || n.Object.UID != linked.UID {
		return node.Entry{}, false
	}
	return n, true
}

// LinkedViewOfNodeClaim returns the view of a managed node from its NodeClaim's entry alone: its NodeClaim, its
// deletion mark, and the Node its entry links and that Node's requirements, without the usage, CSI drivers and daemon
// overhead on the Node's entry, for a reader of the node's identity, labels, conditions and deletion, such as a
// DerivedField of the NodeClaim's entry. Reading its usage panics: read that through ViewOfNodeClaim.
func LinkedViewOfNodeClaim(e Entry) NodeView {
	return NodeView{nodeClaim: e.Object, node: e.Derived.Linked.Node, requirements: e.Derived.Linked.Requirements,
		deleting: bool(e.Derived.Deleting)}
}

// ViewOfNode returns the view of a Node from its own entry, with the usage of its pods: an unmanaged Node, or a managed
// one read by a controller keyed by Node, such as termination, without its NodeClaim. A managed Node's view has no
// NodeClaim and no deletion mark, so its facts are the Node's own; read the managed node's NodeClaim-backed facts, and
// address it, through its NodeClaim's entry (ViewOfNodeClaim).
func ViewOfNode(e node.Entry) NodeView {
	return NodeView{node: e.Object, usage: &e.Derived.Usage, csiDrivers: e.Derived.CSIDrivers, requirements: e.Derived.Requirements, daemonOverhead: e.Derived.DaemonOverhead}
}

// Relinking returns whether the managed node's NodeClaim links a Node the Node store no longer holds, gone or recreated
// under its name, which the link hasn't caught up with: the view reads as in flight, with no usage, so a reader that
// counts the node's capacity, such as the scheduler's existing nodes, skips it rather than see the Node's capacity
// free.
func (v NodeView) Relinking() bool { return v.relinking }

// Key is the node's identity: its NodeClaim's name for a view of a managed node's NodeClaim, and the Node's name for a
// view of a Node's own entry.
func (v NodeView) Key() NodeKey {
	if v.nodeClaim != nil {
		return NodeKey{NodeClaim: v.nodeClaim.Name}
	}
	return NodeKey{Node: v.node.Name}
}

// Managed returns whether Karpenter manages the node: it has a NodeClaim, or its Node isn't Unmanaged, since its owner
// reference names a NodeClaim, or it's registering, with its NodePool label and before the owner reference lands.
func (v NodeView) Managed() bool { return v.nodeClaim != nil || !node.Unmanaged(v.node) }

// Deleting returns whether the node is going away, and its pods are reschedulable. It's the one definition of a
// node's deletion. A managed node's follows its NodeClaim: the disruption queue marked it for deletion, or its
// NodeClaim is being deleted or its instance is terminating (deleted). Only an unmanaged Node's follows the Node's own
// deletion timestamp, so a view of a managed Node without its NodeClaim (ViewOfNode) is never deleting: read a
// managed node's deletion through ViewOfNodeClaim.
func (v NodeView) Deleting() bool {
	if v.nodeClaim != nil {
		return v.deleting || Deleted(v.nodeClaim)
	}
	return v.node != nil && node.Unmanaged(v.node) && !v.node.DeletionTimestamp.IsZero()
}

// Pods is the number of pods bound to the Node that count on it: until each is terminal or gone.
func (v NodeView) Pods() int { return v.usage.Pods }

// NodeName is the Node's name, or "" while the node is in flight. It's what pods' spec.nodeName, DRA slices and
// events compare against: a fact, not the node's identity, which is Key.
func (v NodeView) NodeName() string {
	if v.node == nil {
		return ""
	}
	return v.node.Name
}

// Name is the node's name for logs and messages: the Node's once the node is registered, and the NodeClaim's before.
// Address a node by Key, and match pods by NodeName.
func (v NodeView) Name() string {
	if v.node == nil || (v.nodeClaim != nil && !v.registered()) {
		return v.nodeClaim.Name
	}
	return v.node.Name
}

// NodeClaim is the managed node's NodeClaim, nil for an unmanaged node. It's the store's object: read it, and copy it
// before changing or writing it.
func (v NodeView) NodeClaim() *v1.NodeClaim { return v.nodeClaim }

// Node is the node's Node, nil while it's in flight. It's the store's object: read it, and copy it before changing or
// writing it.
func (v NodeView) Node() *corev1.Node { return v.node }

// ProviderID is the node's providerID: the Node's, or the NodeClaim's without a Node. An unmanaged Node without a
// providerID reads as its name.
func (v NodeView) ProviderID() string {
	if v.node == nil {
		return v.nodeClaim.Status.ProviderID
	}
	if v.node.Spec.ProviderID == "" {
		return v.node.Name
	}
	return v.node.Spec.ProviderID
}

// HostName is the node's hostname label, or its Name without one.
func (v NodeView) HostName() string {
	if h := v.Labels()[corev1.LabelHostname]; h != "" {
		return h
	}
	return v.Name()
}

// registered returns whether a managed node's Node carries the registered label; an unmanaged node is registered.
func (v NodeView) registered() bool { return registered(v.nodeClaim, v.node) }

// registered returns whether a managed node's Node carries the registered label; an unmanaged node, without a
// NodeClaim, is registered.
func registered(nodeClaim *v1.NodeClaim, node *corev1.Node) bool {
	if nodeClaim == nil {
		return true
	}
	return node != nil && node.Labels[v1.NodeRegisteredLabelKey] == "true"
}

// Initialized returns whether a managed node's Node carries the initialized label; an unmanaged node is initialized.
func (v NodeView) Initialized() bool {
	if v.nodeClaim == nil {
		return true
	}
	return v.node != nil && v.node.Labels[v1.NodeInitializedLabelKey] == "true"
}

// Labels are the NodeClaim's until the Node registers, then the Node's.
func (v NodeView) Labels() map[string]string { return nodeLabels(v.nodeClaim, v.node) }

// nodeLabels are the labels of the node a NodeClaim and its Node describe, either of which may be nil but not both:
// the NodeClaim's until the Node registers, then the Node's.
func nodeLabels(nodeClaim *v1.NodeClaim, node *corev1.Node) map[string]string {
	if node == nil {
		return nodeClaim.Labels
	}
	if nodeClaim == nil || registered(nodeClaim, node) {
		return node.Labels
	}
	return nodeClaim.Labels
}

// Requirements are the requirements of the node's labels: the Node's, derived onto its entry from its labels, once
// the node is Complete; before, a managed node's NodeClaim's spec.requirements, built on each read. They're shared:
// Clone them to change them.
func (v NodeView) Requirements() scheduling.SharedRequirements {
	if v.Complete() {
		return v.requirements
	}
	return scheduling.Share(scheduling.NewNodeSelectorRequirementsWithMinValues(v.nodeClaim.Spec.Requirements...))
}

// Complete returns whether the node's labels are known: its Node has registered, or it's unmanaged. A key Requirements
// don't hold is then a label the node doesn't have; before, it's a label the NodeClaim's requirements leave open.
func (v NodeView) Complete() bool { return v.node != nil && v.registered() }

// Annotations are the NodeClaim's until the Node registers, then the Node's.
func (v NodeView) Annotations() map[string]string {
	if v.node == nil {
		return v.nodeClaim.Annotations
	}
	if v.nodeClaim == nil || v.registered() {
		return v.node.Annotations
	}
	return v.nodeClaim.Annotations
}

// RebootInProgress returns whether the node's NodeClaim carries an active (True) Rebooting condition: a reboot has been
// committed and hasn't reached a terminal outcome. It advertises the rebooting node's capacity as returning rather
// than gone, and excludes it from other disruption.
func (v NodeView) RebootInProgress() bool {
	return v.nodeClaim != nil && Rebooting(v.nodeClaim)
}

// Taints are the NodeClaim's until a managed node's Node registers, then the Node's. While a managed node is
// uninitialized or rebooting, they leave out the well-known ephemeral taints, its startup taints and the reboot's
// scheduling fence: a scheduling simulation would otherwise treat those transient taints as permanent and assume pods
// can't schedule to the node, and the rebooting node's capacity is modeled as returning, so it isn't over-provisioned,
// though the real scheduler is fenced.
func (v NodeView) Taints() []corev1.Taint {
	var taints []corev1.Taint
	if (!v.registered() && v.Managed()) || v.node == nil {
		taints = v.nodeClaim.Spec.Taints
	} else {
		taints = v.node.Spec.Taints
	}
	if (!v.Initialized() || v.RebootInProgress()) && v.Managed() {
		return lo.Reject(taints, func(taint corev1.Taint, _ int) bool {
			if scheduling.IsKnownEphemeralTaint(&taint) || taint.MatchTaint(&v1.RebootingNoScheduleTaint) {
				return true
			}
			_, found := lo.Find(v.nodeClaim.Spec.StartupTaints, func(t corev1.Taint) bool { return t.MatchTaint(&taint) })
			return found
		})
	}
	return taints
}

// Capacity is the Node's capacity once a managed node initializes; before, the NodeClaim's in place of each zero or
// missing quantity of the Node's, or the NodeClaim's alone without a Node. It always counts one resources.Node.
func (v NodeView) Capacity() corev1.ResourceList {
	one := corev1.ResourceList{resources.Node: resource.MustParse("1")}
	if !v.Initialized() && v.nodeClaim != nil {
		if v.node != nil {
			return lo.Assign(overrideZero(v.node.Status.Capacity, v.nodeClaim.Status.Capacity), one)
		}
		return lo.Assign(v.nodeClaim.Status.Capacity, one)
	}
	return lo.Assign(v.node.Status.Capacity, one)
}

// Allocatable is the Node's allocatable once a managed node initializes; before, the NodeClaim's in place of each zero
// or missing quantity of the Node's, or the NodeClaim's alone without a Node.
func (v NodeView) Allocatable() corev1.ResourceList {
	if !v.Initialized() && v.nodeClaim != nil {
		if v.node != nil {
			return overrideZero(v.node.Status.Allocatable, v.nodeClaim.Status.Allocatable)
		}
		return v.nodeClaim.Status.Allocatable
	}
	return v.node.Status.Allocatable
}

// overrideZero returns a copy of base with each of overrides' quantities in place of a zero or missing one.
func overrideZero(base, overrides corev1.ResourceList) corev1.ResourceList {
	ret := lo.Assign(base)
	for name, quantity := range overrides {
		if resources.IsZero(ret[name]) {
			ret[name] = quantity
		}
	}
	return ret
}

// Available is Allocatable minus the requests of the pods bound to the Node.
func (v NodeView) Available() corev1.ResourceList {
	return resources.Subtract(v.Allocatable(), v.PodRequests())
}

// PodRequests are the requests of the pods bound to the Node, in a new list, or nil for none.
func (v NodeView) PodRequests() corev1.ResourceList {
	if v.usage.Pods == 0 && len(v.usage.Requests) == 0 {
		return nil
	}
	return withPods(v.usage.Requests, v.usage.Pods)
}

// PodLimits are the limits of the pods bound to the Node, in a new list.
func (v NodeView) PodLimits() corev1.ResourceList { return withPods(v.usage.Limits, v.usage.Pods) }

// DaemonSetRequests are the part of PodRequests from DaemonSet pods, which identifies the resources future DaemonSets
// are expected to consume, in a new list.
func (v NodeView) DaemonSetRequests() corev1.ResourceList {
	return withPods(v.usage.DaemonSetRequests, v.usage.DaemonSetPods)
}

// DaemonOverhead is what the DaemonSets that schedule to the node request of it, without those with DRA requirements
// if ignoreDRA, in a new list, derived onto its Node's entry, and whether the node has it: only while its labels and
// taints are its Node's own, an unmanaged Node's, or an initialized managed Node's that isn't rebooting, which Labels
// and Taints then return. Before, Taints leave out the taints the Node is yet to clear, so a reader computes the
// overhead from them itself.
func (v NodeView) DaemonOverhead(ignoreDRA bool) (corev1.ResourceList, bool) {
	if !v.Complete() || v.Managed() && (!v.Initialized() || v.RebootInProgress()) {
		return nil, false
	}
	return resources.Merge(v.daemonOverhead.For(ignoreDRA)), true
}

// DaemonSetRemaining is the part of the daemon overhead that the DaemonSet pods bound to the node don't request yet,
// none of a resource they request more of, in a new list, and whether the node has its DaemonOverhead. It's computed
// on each read, as the pods bound to the node change.
func (v NodeView) DaemonSetRemaining(ignoreDRA bool) (corev1.ResourceList, bool) {
	overhead, ok := v.DaemonOverhead(ignoreDRA)
	if !ok {
		return nil, false
	}
	return DaemonSetRemaining(overhead, v.DaemonSetRequests()), true
}

// DaemonSetRemaining returns overhead less what the DaemonSet pods bound to a node request, none of a resource they
// request more of: DaemonSet pods may schedule that the overhead doesn't count, such as once labels the DaemonSets
// select appear on the node. It changes overhead in place, and returns it.
func DaemonSetRemaining(overhead, bound corev1.ResourceList) corev1.ResourceList {
	resources.SubtractFrom(overhead, bound)
	for k, q := range overhead {
		if q.AsApproximateFloat64() < 0 {
			q.Set(0)
			overhead[k] = q
		}
	}
	return overhead
}

// DaemonSetLimits are the part of PodLimits from DaemonSet pods, in a new list.
func (v NodeView) DaemonSetLimits() corev1.ResourceList {
	return withPods(v.usage.DaemonSetLimits, v.usage.DaemonSetPods)
}

// DisruptionCost is the node's base disruption cost plus the positive eviction costs of its non-DaemonSet pods.
func (v NodeView) DisruptionCost() float64 {
	return disruptionutils.PerNodeBaseDisruptionCost + v.usage.DisruptionCost
}

// HostPortUsage returns a copy of the host ports the pods bound to the Node use, which the caller may add to.
func (v NodeView) HostPortUsage() *scheduling.HostPortUsage {
	if v.usage.HostPorts == nil {
		return scheduling.NewHostPortUsage()
	}
	return v.usage.HostPorts.DeepCopy()
}

// VolumeUsage returns the volumes the pods bound to the Node mount, by driver, against its CSINode's limits, built for
// the caller, who may add to it.
func (v NodeView) VolumeUsage() *scheduling.VolumeUsage { return v.usage.VolumeUsage(v.csiDrivers) }

// ViewOfLinked returns the view of a managed node from its NodeClaim, its linked Node and that Node's requirements
// alone, without the usage, daemon overhead and deletion mark, for a reader that selects on the node's labels, such as
// a CapacityQuota's selector, from a subset of the NodeClaim's entry.
func ViewOfLinked(nodeClaim *v1.NodeClaim, node *corev1.Node, requirements scheduling.SharedRequirements) NodeView {
	return NodeView{nodeClaim: nodeClaim, node: node, requirements: requirements}
}

// withPods returns a new list of r's quantities, with a pods quantity of pods if pods is positive.
func withPods(r corev1.ResourceList, pods int) corev1.ResourceList {
	out := make(corev1.ResourceList, len(r)+1)
	for name, q := range r {
		out[name] = q.DeepCopy()
	}
	if pods > 0 {
		out[corev1.ResourcePods] = *resource.NewQuantity(int64(pods), resource.DecimalExponent)
	}
	return out
}
