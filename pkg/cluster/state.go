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

// Package cluster holds the cluster's state: a store for each kind Karpenter reads, whose Reader returns the objects
// with the fields Karpenter derives about them, built from the primitives in pkg/state. It wires the kinds' subpackages
// (pvc, pod, csinode, node) into State, and holds the kinds not yet in one, one file per kind. See
// pkg/state/AGENTS.md.
package cluster

import (
	"context"
	"fmt"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/csinode"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// State holds every store's Reader, the indexes on them and the intent handles. Build it once, with New, where the
// operator is wired, start its stores with Register, give each controller the Readers it reads and the intent handles
// it writes, never State itself, so that each constructor says what it reads and writes, and Close it once the manager
// stops.
type State struct {
	// NodePools keeps the fields of each NodePool, by name, and the reservations against its node limit.
	NodePools *NodePools
	// CapacityQuotas keeps the quota enforced from each CapacityQuota, by name, what counts against it, and the
	// reservations against them.
	CapacityQuotas *CapacityQuotas
	// NodeClaims are the managed nodes, by NodeClaim name: each NodeClaim with its Node, that Node's usage and the
	// intent kept about the node.
	NodeClaims *NodeClaims
	// Nodes are the Nodes, by name, with the usage of the pods bound to each. Unmanaged reads the unmanaged ones.
	Nodes *node.Store
	// Pods are the pods, by namespaced name, with what the provisioner decided about each.
	Pods *pod.Store
	// DaemonSets are the DaemonSets, by namespaced name, whose pods the scheduler counts as overhead on the nodes they
	// schedule to.
	DaemonSets *daemonset.Store
	// csiNodes are the CSINodes, by name, whose drivers count on their Nodes' usage.
	csiNodes *csinode.Store
	// PVCs are the PVCs' resolved CSI drivers, which the PVC driver controller feeds.
	PVCs *pvc.Store
	// Cluster is the cluster-wide values, the fields of its one entry.
	Cluster *Clusters
	// NodeClasses are the provider's NodeClasses, by reference: each with the count of the NodePools that reference it
	// and the generation whose instance types are published.
	NodeClasses *NodeClasses
	// InstanceTypes are the provider's instance types and offerings, by NodeClass and name, which the instance type
	// feed publishes through InstanceTypePublisher. Its NodePool reads a NodePool's, with its NodeOverlays applied.
	InstanceTypes *InstanceTypes
	// NodeOverlays are the NodeOverlays, by name, which the store follows with the NodeOverlay feature gate.
	NodeOverlays *NodeOverlays
	// RepairPolicyMatcher is the matcher the Node store matches each Node's conditions with, or nil when node repair is
	// disabled.
	RepairPolicyMatcher *repair.PolicyMatcher

	// NodeClaimsByProviderID indexes the NodeClaims by providerID, for code that starts from a Node's providerID, before or
	// without its owner reference: termination, legacy repair, pod events, the eviction queue's reason, and the Node and
	// ResourceSlice event mapping of the NodeClaim lifecycle and consistency controllers.
	NodeClaimsByProviderID *NodeClaimIndex[string]
	// NodesByProviderID indexes the Nodes by providerID, for code that matches a NodeClaim to its Nodes by providerID,
	// whether or not they're linked, and every one of them: the NodeClaim garbage collection, consistency and reboot
	// controllers.
	NodesByProviderID *node.Index[string]
	// PodsByNode indexes the pods by spec.nodeName.
	PodsByNode *pod.Index[string]
	// PodsByNamespacedNode indexes the pods bound to a Node by their namespace and Node, which the scheduler's topology
	// reads Node by Node with each group's namespaces and selector.
	PodsByNamespacedNode *pod.Index[pod.NamespacedNode]
	// PodsByDaemonSet indexes the pods by the DaemonSet that controls them, whose newest pod DaemonSetPod samples.
	PodsByDaemonSet *pod.Index[types.NamespacedName]
	// PodsBySimulatedNodeClaim indexes the pods by the NodeClaim the provisioner's most recent scheduling simulation of
	// each placed it on.
	PodsBySimulatedNodeClaim *pod.SchedulingIndex[string]

	// Deletion is the handle of the deletion marks on NodeClaims, for the disruption queue, their one writer.
	Deletion *Deletion
	// Nomination is the handle of the nominations of NodeClaims for pending pods, for the provisioner, their one
	// writer.
	Nomination *Nomination
	// BufferPods is the handle of the buffer pod counts on NodeClaims, for the provisioner, their one writer.
	BufferPods *BufferPods
	// PodScheduling is the handle of what the provisioner decides about each pod as it schedules it, for the
	// provisioner and the provisioning pod controller, which acks the pods it triggers the provisioner for.
	PodScheduling *pod.Scheduling
	// Registrations is the handle of the launch outcomes recorded on NodePools, for the NodeClaim lifecycle controller,
	// their one writer.
	Registrations *Registrations
	// DriftBackoffs holds the drift back-off level and window on NodePools, for disruption, their one writer.
	DriftBackoffs *DriftBackoffs

	// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, and of each
	// NodeClass's overlay evaluation, for the nodeoverlay controller, their one writer.
	Adjustments *Adjustments

	// InstanceTypePublisher is the handle of the instance type and offering stores and of each NodeClass's published
	// generation, for the instance type feed, their one writer.
	InstanceTypePublisher *InstanceTypePublisher

	// stores are every store New built, which Close closes.
	stores []interface{ Close() }
}

// Options configure the state New builds.
type Options struct {
	repairPolicyMatcher *repair.PolicyMatcher
	sources             Sources
}

// WithRepairPolicyMatcher makes the Node store match each Node against the repair policies as it changes. Node repair
// reads the same matcher back through State.RepairPolicyMatcher.
func WithRepairPolicyMatcher(matcher *repair.PolicyMatcher) option.Function[Options] {
	return func(o *Options) { o.repairPolicyMatcher = matcher }
}

// Sources returns where cluster state reads the newest version of each object of obj's kind, or nil for a kind it
// doesn't follow.
type Sources func(obj client.Object) state.Newest

// WithSources reads each kind's newest versions from sources rather than the overlay client's Sources: a unit test's
// statetest.Objects, filled in place of the overlay, or a suite's env.Sources, the overlay's Sources as its client
// observes them.
func WithSources(sources Sources) option.Function[Options] {
	return func(o *Options) { o.sources = sources }
}

// Kinds are the kinds core's cluster state follows, which the overlay client must overlay: each object store reads its
// kind's newest version through the overlay. CapacityQuotas and NodeOverlays are overlaid, and so followed, only with
// their feature gates, since their CRDs are installed only with them. The kinds of NodeClass the cloud provider
// supports aren't among them: New overlays its GetSupportedNodeClasses on the client it's given.
func Kinds(ctx context.Context) []client.Object {
	kinds := []client.Object{&v1.NodeClaim{}, &v1.NodePool{}, &corev1.Node{}, &corev1.Pod{}, &storagev1.CSINode{}, &appsv1.DaemonSet{}}
	if options.FromContext(ctx).FeatureGates.CapacityQuota {
		kinds = append(kinds, &autoscalingv1beta1.CapacityQuota{})
	}
	if options.FromContext(ctx).FeatureGates.NodeOverlay {
		kinds = append(kinds, &v1alpha1.NodeOverlay{})
	}
	return kinds
}

// New builds every store, in dependency order. Each object store follows its kind's newest versions through
// kubeClient, an overlay.Client that overlays Kinds, on which New overlays cloudProvider's GetSupportedNodeClasses, so
// that the provider is the one source of the NodeClass kinds; kubeClient must not have written them yet. ctx carries
// the options derived fields read, such as the feature gates that decide a pod's disruption cost, and cloudProvider's
// node classes decide which NodeClaims the NodeClaim store holds.
func New(ctx context.Context, clk clock.Clock, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, opts ...option.Function[Options]) State {
	o := option.Resolve(opts...)
	sources := o.sources
	if sources == nil {
		overlaid, ok := kubeClient.(*overlay.Client)
		if !ok {
			panic("cluster state reads each kind's newest versions through an overlay.Client")
		}
		nodeClasses := lo.Map(cloudProvider.GetSupportedNodeClasses(), func(nodeClass status.Object, _ int) client.Object { return nodeClass })
		if err := overlaid.Overlay(ctx, nodeClasses...); err != nil {
			panic(fmt.Sprintf("overlaying the cloud provider's NodeClasses, %s", err))
		}
		sources = func(obj client.Object) state.Newest {
			src, err := overlaid.Source(obj)
			if err != nil {
				return nil
			}
			return src
		}
	}
	quotas := sources(&autoscalingv1beta1.CapacityQuota{})
	if quotas == nil {
		quotas = none{}
	}
	overlays := sources(&v1alpha1.NodeOverlay{})
	if overlays == nil {
		overlays = none{}
	}
	required := sources
	sources = func(obj client.Object) state.Newest {
		src := required(obj)
		if src == nil {
			panic(fmt.Sprintf("cluster state follows %T, which kubeClient doesn't overlay", obj))
		}
		return src
	}
	managed := lo.Map(cloudProvider.GetSupportedNodeClasses(), func(nodeClass status.Object, _ int) schema.GroupKind {
		return object.GVK(nodeClass).GroupKind()
	})
	pods := pod.New(clk, sources(&corev1.Pod{}))
	nodeClaims := newNodeClaims(clk, sources(&v1.NodeClaim{}), managed)
	nodes := node.New(sources(&corev1.Node{}))
	csiNodes := csinode.New(sources(&storagev1.CSINode{}))
	daemonSets := daemonset.New(sources(&appsv1.DaemonSet{}))
	pvcs := pvc.New()
	clusters := newClusters()
	if o.repairPolicyMatcher != nil {
		nodes.DeriveRepairMatches(o.repairPolicyMatcher)
	}
	nodes.DeriveCSIDrivers(csiNodes)
	// Each DaemonSet's newest pod, then each Node's daemon overhead, by every DaemonSet's Template.
	daemonSets.DeriveLatest(pods.Reader)
	nodes.DeriveDaemonOverhead(daemonSets)
	// The pods' usage on the Node they're bound to, reading the drivers of the PVCs they mount, then each tracked Node's
	// entry on its NodeClaim's.
	pods.DeriveVolumes(pvcs)
	nodes.DerivePodUsage(ctx, pods)
	nodeClaims.deriveNodes(nodes)
	nodeClaims.deriveNominations(pods)
	clusters.deriveNodeClaims(nodeClaims)
	clusters.deriveUnmanagedNodes(nodes)
	nodeClasses := newNodeClasses(clk, sources, cloudProvider.GetSupportedNodeClasses())
	instanceTypes := newInstanceTypes(ctx, nodeClasses)
	nodeClaims.deriveInstanceTypes(instanceTypes)
	nodeClaims.deriveLaunchCapacity()
	nodePools := newNodePools(clk, sources(&v1.NodePool{}), nodeClaims, nodes, o.repairPolicyMatcher)
	quotaState := newCapacityQuotas(options.FromContext(ctx).FeatureGates.CapacityQuota, clk, quotas, nodeClaims, nodes)
	nodeOverlays := newNodeOverlays(overlays)
	adjustments := newAdjustments(instanceTypes, nodeClasses)
	nodeClaims.deriveCost(ctx)
	stores := []interface{ Close() }{nodeClaims.store, nodeClaims.bufferPods, nodes, pods, csiNodes, daemonSets, pvcs, clusters.store,
		nodePools.store, nodePools.registrations.store, quotaState.quotas, instanceTypes.store, instanceTypes.offerings,
		nodeOverlays.store, adjustments.capacity, adjustments.price}
	for _, k := range nodeClasses.kinds {
		stores = append(stores, k.store, k.progress)
	}
	return State{
		NodePools:                nodePools,
		CapacityQuotas:           quotaState,
		NodeClaims:               nodeClaims,
		Nodes:                    nodes,
		Pods:                     pods,
		DaemonSets:               daemonSets,
		csiNodes:                 csiNodes,
		PVCs:                     pvcs,
		Cluster:                  clusters,
		NodeClasses:              nodeClasses,
		InstanceTypes:            instanceTypes,
		NodeOverlays:             nodeOverlays,
		RepairPolicyMatcher:      o.repairPolicyMatcher,
		NodeClaimsByProviderID:   nodeClaims.byProviderID,
		NodesByProviderID:        nodes.ByProviderID(),
		PodsByNode:               pods.ByNode(),
		PodsByNamespacedNode:     pods.ByNamespacedNode(),
		PodsByDaemonSet:          pods.ByDaemonSet(),
		PodsBySimulatedNodeClaim: pods.Schedulings().BySimulatedNodeClaim(),
		Deletion:                 newDeletion(clk, nodeClaims, nodePools),
		Nomination:               newNomination(nodeClaims),
		BufferPods:               newBufferPods(nodeClaims),
		PodScheduling:            pod.NewScheduling(clk, pods),
		Registrations:            newRegistrations(nodePools),
		DriftBackoffs:            newDriftBackoffs(nodePools),
		Adjustments:              adjustments,
		InstanceTypePublisher:    newInstanceTypePublisher(instanceTypes, nodeClasses),
		stores:                   stores,
	}
}

// Close stops every store New built: each stops following the overlay, each Derive into it stops, and every intent
// lapse and claim expiry timer stops. The stores keep the entries they hold. The operator closes State once the
// manager stops; a suite closes the State it builds for each spec. It's idempotent.
func (s *State) Close() {
	for _, store := range s.stores {
		store.Close()
	}
}

// none is the source of CapacityQuotas when the overlay doesn't overlay them, as without their feature gate: it holds
// nothing, and is synced.
type none struct{}

func (none) Get(types.NamespacedName) (client.Object, bool) { return nil, false }
func (none) Keys() []types.NamespacedName                   { return nil }
func (none) Subscribe(func(types.NamespacedName)) func()    { return func() {} }
func (none) HasSynced() bool                                { return true }
func (none) Holds(types.NamespacedName, types.UID) bool     { return false }

// Register adds every shared object store as a manager runnable, once, so that each applies what its source holds
// once the manager's caches sync. A controller reading them declares it with state.Requires, which holds
// its workers until they're synced. It registers no controller: controllers.NewControllers builds every controller.
func (s State) Register(m manager.Manager) error {
	stores := []manager.Runnable{s.NodeClaims.store, s.Nodes, s.Pods, s.csiNodes, s.DaemonSets, s.NodePools.store}
	for _, k := range s.NodeClasses.kinds {
		stores = append(stores, k.store)
	}
	// The CapacityQuota store follows its source only with the CapacityQuota feature gate, and the NodeOverlay store only
	// with the NodeOverlay feature gate.
	if s.CapacityQuotas.follows {
		stores = append(stores, s.CapacityQuotas.quotas)
	}
	if s.InstanceTypes.overlays {
		stores = append(stores, s.NodeOverlays.store)
	}
	for _, store := range stores {
		if err := m.Add(store); err != nil {
			return fmt.Errorf("adding cluster state store, %w", err)
		}
	}
	return nil
}
