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
// with the fields Karpenter derives about them, built from the primitives in operatorpkg/state. It wires the kinds' subpackages
// into State, and holds no kind of its own. See pkg/cluster/AGENTS.md.
package cluster

import (
	"context"
	"fmt"
	"sync/atomic"

	"sigs.k8s.io/karpenter/pkg/cluster/capacitybuffer"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/lookup"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"

	"github.com/awslabs/operatorpkg/controller"
	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	resourcev1 "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/pdb"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/cluster/resourceslice"
	"sigs.k8s.io/karpenter/pkg/cluster/virtualpods"
	"sigs.k8s.io/karpenter/pkg/cluster/volumeattachment"
	"sigs.k8s.io/karpenter/pkg/cluster/vpa"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// State holds every store, built once with New where the operator is wired, the Writers of each store's permit and
// note fields, which each store's builder attaches, the handles of the permits more than one writer shares, and the
// startup gate every store joins as New builds it. Start its stores and the hydrators that fill them with
// RegisterHydrators, register the controllers with RegisterControllers, which holds them behind the gate until the
// state is hydrated, give each controller the Readers it reads, the stores it writes and the Writers it writes through,
// never State itself, so that each constructor says what it reads and writes, and Close it once the manager stops.
type State struct {
	// NodePools keeps the fields of each NodePool, by name, and the permits against its node limit.
	NodePools *nodepool.Store
	// NodePoolWriters are the writers of the NodePools' permit and note fields.
	NodePoolWriters nodepool.Writers
	// CapacityQuotas keeps the quota enforced from each CapacityQuota, by name, what counts against it, and the
	// permits against them.
	CapacityQuotas *capacityquota.Store
	// CapacityQuotaWriters are the writers of the CapacityQuotas' permit field.
	CapacityQuotaWriters capacityquota.Writers
	// NodeClaims are the managed nodes, by NodeClaim name: each NodeClaim with its Node, that Node's usage and the
	// permits and notes on the node.
	NodeClaims *nodeclaim.Store
	// NodeClaimWriters are the writers of the NodeClaims' permit and note fields.
	NodeClaimWriters nodeclaim.Writers
	// Nodes are the Nodes, by name, with the usage of the pods bound to each. node.UnmanagedNodes reads the unmanaged
	// ones.
	Nodes *node.Store
	// Pods are the pods, by namespaced name, with what the provisioner decided about each.
	Pods *pod.Store
	// PodWriters are the writers of the pods' note fields.
	PodWriters pod.Writers
	// DaemonSets are the DaemonSets, by namespaced name, whose pods the scheduler counts as overhead on the nodes they
	// schedule to.
	DaemonSets *daemonset.Store
	// csiNodes are the CSINodes, by name, whose drivers count on their Nodes' usage.
	csiNodes *node.CSINodeStore
	// PVCs are the PVCs' resolved CSI drivers, which the PVC driver controller feeds.
	PVCs *pvc.Store
	// Cluster is the cluster-wide values, the fields of its one entry.
	Cluster *cluster.Store
	// NodeClasses are the provider's NodeClasses, a store per kind.
	NodeClasses *nodeclass.Stores
	// InstanceTypes are the provider's instance types and offerings, by NodeClass and name, stores that follow the
	// provider's offering source. instancetype.NodePool reads a NodePool's, with its NodeOverlays applied.
	InstanceTypes *instancetype.Stores
	// NodeOverlays are the NodeOverlays, by name, which the store follows with the NodeOverlay feature gate.
	NodeOverlays *nodeoverlay.Store
	// NodeOverlayWriters are the writers of the NodeOverlays' note field.
	NodeOverlayWriters nodeoverlay.Writers
	// PDBs are the PodDisruptionBudgets, by namespaced name, each with its budget parsed (pdb.Derived.Budget).
	PDBs *pdb.Store
	// VolumeAttachments are the VolumeAttachments, by name, indexed by the Node each attaches to.
	VolumeAttachments *volumeattachment.Store
	// ResourceSlices are the ResourceSlices, by name, indexed by the Node each is local to, which the store follows
	// without --ignore-dra-requests.
	ResourceSlices *resourceslice.Store
	// CapacityBuffers are the CapacityBuffers, by namespaced name, which the store follows with the CapacityBuffer
	// feature gate.
	CapacityBuffers *capacitybuffer.Store
	// Lookup reads the kinds no store holds, which the scheduler reads by key or by namespace a few times a pass.
	Lookup *lookup.Lookup
	// VirtualPods are the virtual pods of the CapacityBuffers ready for provisioning, which the CapacityBuffer controller
	// keeps and the provisioner schedules, hydrated once through the overlay client New is given.
	VirtualPods *virtualpods.Cache
	// Devices are the devices the cluster's ResourceClaims have allocated, which the device allocation feed fills
	// without --ignore-dra-requests.
	Devices *deviceallocation.Devices
	// RepairPolicyMatcher is the matcher the Node store matches each Node's conditions with, or nil when node repair is
	// disabled.
	RepairPolicyMatcher *repair.PolicyMatcher

	// Replicas is the handle of the permits against the NodePools' NodeClaims counts, for static provisioning and
	// disruption, its two writers, so New makes it of NodePoolWriters.NodeClaims.
	Replicas *nodepool.Replicas
	// Adjustments is the handle of the NodeOverlays' adjustments of the instance types and offerings, plain stores, for
	// the NodeOverlay evaluation, their one writer.
	Adjustments *nodeoverlay.Adjustments
	// Predictions are the predicted requests of the workloads, by each prediction source's record, which New builds
	// WithPredictions, and is nil without: the VPA prediction feed, WithVPAPrediction, writes them, and the provisioner
	// and disruption read them with the PredictionEnabled feature gate.
	Predictions *prediction.Store

	// clock is the clock the stores and the handles New makes read.
	clock clock.Clock
	// capacityQuotas is the CapacityQuota feature gate, with which LaunchPermits holds permits against the quotas.
	capacityQuotas bool
	// followsOverlays is the NodeOverlay feature gate, with which RegisterHydrators registers the NodeOverlay
	// evaluation, and the gate waits for it.
	followsOverlays bool
	// cloudProvider is the provider whose offering source InstanceTypes follow, and which the NodeClass controller,
	// which RegisterHydrators registers, hands each NodeClass.
	cloudProvider cloudprovider.CloudProvider
	// predictions is Predictions with the PredictionEnabled feature gate, which the gate waits for, or nil.
	predictions *prediction.Store
	// vpa makes RegisterHydrators register the VPA prediction feed into predictions.
	vpa bool
	// allocatesDevices is !--ignore-dra-requests, with which RegisterHydrators registers the device allocation feed, and the gate
	// waits for Devices to hydrate.
	allocatesDevices bool
	// pvcsListed is whether the PVC driver feed has resolved the driver of every PVC its initial list held
	// (pvc.Controller.Hydrate): the PVC store has no source of its own, so the gate waits on it as on a store's sync.
	pvcsListed *atomic.Bool
	// gate is the startup gate every store New built joined, which RegisterControllers holds the controllers behind
	// until the state is hydrated, RegisterHydrators adds the object stores to the manager by, and Close closes them
	// by.
	gate *state.Gate
}

// Options configure the state New builds.
type Options struct {
	repairPolicyMatcher *repair.PolicyMatcher
	predictionReader    client.Reader
	vpa                 bool
}

// WithPredictions makes New build the prediction store, State.Predictions, which resolves pods' owners through
// kubeClient, and makes the startup gate, with the PredictionEnabled feature gate, wait for it to hydrate: for a
// prediction source to mark it hydrated once it has listed what it predicts from. With the feature gate, a source must
// be registered, such as WithVPAPrediction's, or the gate fails the manager once the store doesn't hydrate within the
// manager's CacheSyncTimeout.
func WithPredictions(kubeClient client.Reader) option.Function[Options] {
	return func(o *Options) { o.predictionReader = kubeClient }
}

// WithVPAPrediction makes RegisterHydrators register the VPA prediction feed, a hydrator, as the source of WithPredictions'
// store, State.Predictions, which it holds the one Writer of, with the PredictionEnabled feature gate: Karpenter then
// uses VPA recommendations to size nodes during provisioning and disruption. Only VPAs targeting built-in workloads
// (Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob, ReplicationController) are applied. The feed records
// the events it decides on on the store, which the gated pkg/controllers/vpa controller publishes.
func WithVPAPrediction() option.Function[Options] {
	return func(o *Options) { o.vpa = true }
}

// WithRepairPolicyMatcher makes the Node store match each Node against the repair policies as it changes. Node repair
// reads the same matcher back through State.RepairPolicyMatcher.
func WithRepairPolicyMatcher(matcher *repair.PolicyMatcher) option.Function[Options] {
	return func(o *Options) { o.repairPolicyMatcher = matcher }
}

// Kinds are the kinds core's cluster state follows, which the overlay client must overlay: each object store reads its
// kind's newest version through the overlay. CapacityQuotas, NodeOverlays and CapacityBuffers are overlaid, and so
// followed, only with their feature gates, since their CRDs are installed only with them, and ResourceSlices only
// without --ignore-dra-requests, since resource.k8s.io is read only with DRA. The kinds of NodeClass the cloud provider
// supports aren't among them: New overlays its GetSupportedNodeClasses on the client it's given.
func Kinds(ctx context.Context) []client.Object {
	kinds := []client.Object{&v1.NodeClaim{}, &v1.NodePool{}, &corev1.Node{}, &corev1.Pod{}, &storagev1.CSINode{}, &appsv1.DaemonSet{},
		&policyv1.PodDisruptionBudget{}, &storagev1.VolumeAttachment{}}
	if options.FromContext(ctx).FeatureGates.CapacityQuota {
		kinds = append(kinds, &autoscalingv1beta1.CapacityQuota{})
	}
	if options.FromContext(ctx).FeatureGates.NodeOverlay {
		kinds = append(kinds, &v1alpha1.NodeOverlay{})
	}
	if options.FromContext(ctx).FeatureGates.CapacityBuffer {
		kinds = append(kinds, &autoscalingv1beta1.CapacityBuffer{})
	}
	if !options.FromContext(ctx).IgnoreDRARequests {
		kinds = append(kinds, &resourcev1.ResourceSlice{})
	}
	return kinds
}

// Sources are what cluster state follows each kind's newest versions through: an overlay client's Sources, onto which
// New overlays the cloud provider's kinds of NodeClass, and its reads, through which Lookup reads the kinds no store
// holds. An *overlay.Client is one; cluster state reads it, and writes nothing through it.
type Sources interface {
	client.Reader
	Overlay(ctx context.Context, kinds ...client.Object) error
	Source(obj client.Object) (*overlay.Source, error)
}

// New builds every store, in dependency order. Each object store follows its kind's newest versions through overlaid,
// the overlay client, which overlays Kinds, on which New overlays cloudProvider's GetSupportedNodeClasses, so that the
// provider is the one source of the NodeClass kinds; the client must not have written them yet. ctx carries the options
// derived fields read, such as the feature gates that decide a pod's disruption cost, and cloudProvider's node classes
// decide which NodeClaims the NodeClaim store holds.
//
//statelint:wiring
func New(ctx context.Context, clk clock.Clock, overlaid Sources, cloudProvider cloudprovider.CloudProvider, opts ...option.Function[Options]) State {
	o := option.Resolve(opts...)
	nodeClassKinds := lo.Map(cloudProvider.GetSupportedNodeClasses(), func(nodeClass status.Object, _ int) client.Object { return nodeClass })
	if err := overlaid.Overlay(ctx, nodeClassKinds...); err != nil {
		panic(fmt.Sprintf("overlaying the cloud provider's NodeClasses, %s", err))
	}
	// CapacityQuotas, NodeOverlays and CapacityBuffers are overlaid only with their feature gates, and ResourceSlices only
	// without --ignore-dra-requests: without one, its store follows no source, so it holds nothing, is synced, and
	// does nothing as a runnable.
	optional := func(obj client.Object) *overlay.Source {
		src, err := overlaid.Source(obj)
		if err != nil {
			return nil
		}
		return src
	}
	sources := func(obj client.Object) *overlay.Source {
		src, err := overlaid.Source(obj)
		if err != nil {
			panic(fmt.Sprintf("cluster state follows %T, %s", obj, err))
		}
		return src
	}
	managed := lo.Map(cloudProvider.GetSupportedNodeClasses(), func(nodeClass status.Object, _ int) schema.GroupKind {
		return object.GVK(nodeClass).GroupKind()
	})
	// Each store is built with the Derivers from the stores before it: the PVCs' drivers onto the pods that mount
	// them; each DaemonSet's newest pod; each Node's CSINode drivers, daemon overhead by every DaemonSet's Template, and
	// the usage of the pods bound to it; then the instance types and offerings, with the NodeOverlays' adjustments;
	// then each tracked Node's entry, the pods' nominations and the instance types onto each NodeClaim's entry; then
	// the cluster's, the NodePools' and the CapacityQuotas' counts.
	g := state.NewGate()
	s := State{gate: g, clock: clk, capacityQuotas: options.FromContext(ctx).FeatureGates.CapacityQuota}
	s.PVCs = pvc.New(g)
	s.Pods, s.PodWriters = pod.New(g, clk, sources(&corev1.Pod{}), s.PVCs.Reader)
	s.csiNodes = node.NewCSINodes(g, sources(&storagev1.CSINode{}))
	s.DaemonSets = daemonset.New(g, sources(&appsv1.DaemonSet{}), s.Pods.Reader)
	s.VolumeAttachments = volumeattachment.New(g, sources(&storagev1.VolumeAttachment{}))
	s.Nodes = node.New(ctx, g, sources(&corev1.Node{}), s.Pods.Reader, s.csiNodes.Reader, s.DaemonSets.Reader, s.VolumeAttachments.Reader, o.repairPolicyMatcher)
	s.NodeClasses = nodeclass.New(g, clk, sources, cloudProvider.GetSupportedNodeClasses())
	s.Adjustments = nodeoverlay.NewAdjustments(g)
	s.InstanceTypes = instancetype.New(ctx, g, cloudProvider.Offerings(), s.NodeClasses, s.Adjustments.Capacity(), s.Adjustments.Price(), s.Adjustments.Evaluations())
	s.NodeClaims, s.NodeClaimWriters = nodeclaim.New(ctx, g, clk, sources(&v1.NodeClaim{}), managed, s.Nodes.Reader, s.InstanceTypes)
	s.Cluster = cluster.New(s.NodeClaims.Reader, s.Nodes.Reader)
	s.NodePools, s.NodePoolWriters = nodepool.New(g, clk, sources(&v1.NodePool{}), s.NodeClaims.Reader, s.Nodes.Reader, o.repairPolicyMatcher)
	s.CapacityQuotas, s.CapacityQuotaWriters = capacityquota.New(g, clk, optional(&autoscalingv1beta1.CapacityQuota{}), s.NodeClaims.Reader, s.Nodes.Reader)
	s.NodeOverlays, s.NodeOverlayWriters = nodeoverlay.New(g, optional(&v1alpha1.NodeOverlay{}))
	s.PDBs = pdb.New(g, sources(&policyv1.PodDisruptionBudget{}))
	s.ResourceSlices = resourceslice.New(g, optional(&resourcev1.ResourceSlice{}))
	s.CapacityBuffers = capacitybuffer.New(g, optional(&autoscalingv1beta1.CapacityBuffer{}))
	s.Replicas = nodepool.NewReplicas(clk, s.NodePoolWriters.NodeClaims)
	if o.predictionReader != nil {
		s.Predictions = prediction.NewStore(o.predictionReader)
	}
	s.Lookup = lookup.New(overlaid)
	s.VirtualPods = virtualpods.NewVirtualPodCache(overlaid)
	s.Devices = deviceallocation.NewDevices()
	s.RepairPolicyMatcher = o.repairPolicyMatcher
	s.followsOverlays = options.FromContext(ctx).FeatureGates.NodeOverlay
	s.cloudProvider = cloudProvider
	s.predictions = lo.Ternary(options.FromContext(ctx).FeatureGates.PredictionEnabled, s.Predictions, nil)
	s.vpa = o.vpa
	s.allocatesDevices = !options.FromContext(ctx).IgnoreDRARequests
	s.pvcsListed = &atomic.Bool{}
	s.await()
	return s
}

// PVCDriverFeed returns the PVC driver feed of the PVC store, a hydrator that reads the PVCs, their PersistentVolumes
// and StorageClasses through kubeClient, and records its initial list as the gate waits for it. RegisterHydrators registers one.
func (s State) PVCDriverFeed(kubeClient client.Reader) *pvc.Controller {
	return pvc.NewController(kubeClient, s.PVCs, s.pvcsListed)
}

// Close stops every store New built, each of which joined the gate, and the prediction store: each stops following the
// overlay, each Deriver into it stops, and every hold expiry timer stops. The stores keep the entries they hold.
// The operator closes State once the manager stops; a suite closes the State it builds for each spec. It's idempotent.
func (s *State) Close() {
	s.gate.Close()
	if s.Predictions != nil {
		s.Predictions.Close()
	}
}

// RegisterHydrators adds every object store New built as a manager runnable, once, through the gate they joined, so
// that each applies what its source holds once the manager's caches sync, and registers the hydrators through the gate, which doesn't hold them, since it
// waits on what they fill: the NodeClass controller, which hands the offering source each NodeClass, the PVC driver feed, without --ignore-dra-requests the device
// allocation feed, with the NodeOverlay feature gate the NodeOverlay evaluation, and, with the PredictionEnabled
// feature gate and WithVPAPrediction, the VPA prediction feed. A hydrator starts at once, and waits only on the stores
// it reads, through its sources. The controllers, which controllers.NewControllers builds, are registered through
// RegisterControllers, which holds them until the state is hydrated.
func (s State) RegisterHydrators(ctx context.Context, m manager.Manager) error {
	hydrators := []controller.Controller{
		instancetype.NewController(s.cloudProvider.Offerings(), s.NodeClasses),
		s.PVCDriverFeed(m.GetClient()),
	}
	if s.followsOverlays {
		hydrators = append(hydrators, nodeoverlay.NewController(s.NodeOverlays, s.NodeOverlayWriters.Validation, s.NodePools.Reader, s.InstanceTypes, s.Adjustments))
	}
	if s.allocatesDevices {
		hydrators = append(hydrators, deviceallocation.NewController(m.GetClient(), s.Devices))
	}
	if s.predictions != nil && s.vpa {
		hydrators = append(hydrators, vpa.NewController(m.GetClient(), prediction.NewWriter(s.predictions)))
	}
	return s.gate.RegisterHydrators(ctx, m, hydrators...)
}
