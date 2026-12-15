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

package provisioning

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/operator/writer"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	clustercapacitybuffer "sigs.k8s.io/karpenter/pkg/cluster/capacitybuffer"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/lookup"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	clusterpdb "sigs.k8s.io/karpenter/pkg/cluster/pdb"
	clusterpvc "sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/resourceslice"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/awslabs/operatorpkg/singleton"
	"github.com/awslabs/operatorpkg/status"

	"sigs.k8s.io/karpenter/pkg/cluster/virtualpods"

	"github.com/samber/lo"
	"go.uber.org/multierr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/operator/options"

	karpenterstate "github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	scheduler "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling/dynamicresources"
	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	daemonsetutils "sigs.k8s.io/karpenter/pkg/utils/daemonset"
	nodepoolutils "sigs.k8s.io/karpenter/pkg/utils/nodepool"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// LaunchOptions are the set of options that can be used to trigger certain
// actions and configuration during scheduling
type LaunchOptions struct {
	RecordPodNomination bool
	Reason              string
}

// RecordPodNomination causes nominate pod events to be recorded against the node.
func RecordPodNomination(o *LaunchOptions) {
	o.RecordPodNomination = true
}

func WithReason(reason string) func(*LaunchOptions) {
	return func(o *LaunchOptions) { o.Reason = reason }
}

// Provisioner waits for enqueued pods, batches them, creates capacity and binds the pods to the capacity.
type Provisioner struct {
	cloudProvider  cloudprovider.CloudProvider
	kubeClient     writer.Client
	batcher        *Batcher[types.UID]
	volumeTopology *scheduler.VolumeTopology
	// nodeClaims are the managed nodes, nodes the Nodes, of which the unmanaged ones are capacity too, pods the pods,
	// and clusters the cluster-wide counts. The provisioner notes the nominations and buffer pods on nodeClaims, what
	// it decides about each pod on pods, and requests the permits against nodePools' and capacityQuotas' limits.
	nodeClaims *nodeclaim.Store
	nodes      node.Reader
	pods       *clusterpod.Store
	clusters   cluster.Reader
	// daemonSets are the DaemonSets, each counted on the nodes it schedules to by its newest pod, or its template.
	daemonSets daemonset.Reader
	// instanceTypes are read for each NodePool's instance types, with its NodeOverlays applied, and nodeClasses wake a
	// pass that waits for a NodePool's pending instance types.
	instanceTypes   *instancetype.Stores
	nodeClasses     *nodeclass.Stores
	nodePools       *clusternodepool.Store
	capacityQuotas  *capacityquota.Store
	recorder        events.Recorder
	cm              *pretty.ChangeMonitor
	clock           clock.Clock
	devices         *deviceallocation.Devices
	virtualPodCache *virtualpods.Cache
	predictionStore *prediction.Store
	// lookup reads the kinds no store holds, which the scheduler reads, and pdbs the PodDisruptionBudgets, which decide
	// which pods can reschedule now.
	lookup *lookup.Lookup
	pdbs   clusterpdb.Reader
	// capacityBuffers are the CapacityBuffers, whose Provisioning condition the provisioner sets after each pass.
	capacityBuffers clustercapacitybuffer.Reader
	// resourceSlices are the published ResourceSlices, the DRA allocator's universe of in-cluster devices.
	resourceSlices resourceslice.Reader
	// nomination is the handle of the nominations the provisioner notes on NodeClaims, bufferPods that of the buffer
	// pods its last pass placed on each NodeClaim's node, podScheduling that of what it decides about each pod, and
	// usage and quotas those of the permits it requests against the NodePools' and CapacityQuotas' limits, each
	// written through the stores' Writers.
	nomination    *nodeclaim.Nomination
	bufferPods    *nodeclaim.BufferPods
	podScheduling *clusterpod.Scheduling
	usage         *clusternodepool.Usage
	quotas        *capacityquota.Usage
	// launches holds a created NodeClaim's limit permits until its launch times out.
	launches *karpentercluster.LaunchPermits
	// awaiting is whether the last pass consumed a batch, then waited for the NodeClaims launching to launch, or for a
	// NodePool's pending instance types: the pass the wait's end wakes schedules that batch without waiting on the
	// batcher for a trigger it already consumed, and drains the triggers armed meanwhile, which don't wake it.
	awaiting atomic.Bool
	// capacityChanged is whether an offering's terms or an instance type's shape changed since a pass last read it.
	capacityChanged atomic.Bool
}

// NewProvisioner returns the provisioner. It writes the nominations and buffer pods through nodeClaimWriters, what it
// decides about each pod through podWriters, and the permits against the NodePools' and CapacityQuotas' limits
// through launches (cluster.State.LaunchPermits): of each, only the writers of the fields it writes.
func NewProvisioner(kubeClient writer.Client, recorder events.Recorder, cloudProvider cloudprovider.CloudProvider,
	nodeClaims *nodeclaim.Store, nodeClaimWriters nodeclaim.Writers, nodes node.Reader, pods *clusterpod.Store, podWriters clusterpod.Writers,
	clusters cluster.Reader, daemonSets daemonset.Reader, instanceTypes *instancetype.Stores, nodePools *clusternodepool.Store,
	launches *karpentercluster.LaunchPermits, capacityQuotas *capacityquota.Store, clock clock.Clock,
	devices *deviceallocation.Devices, virtualPodCache *virtualpods.Cache, predictionStore *prediction.Store, lookups *lookup.Lookup,
	pdbs clusterpdb.Reader, capacityBuffers clustercapacitybuffer.Reader, resourceSlices resourceslice.Reader, pvcs clusterpvc.Reader,
) *Provisioner {
	p := &Provisioner{
		batcher:        NewBatcher[types.UID](clock),
		cloudProvider:  cloudProvider,
		kubeClient:     kubeClient,
		volumeTopology: scheduler.NewVolumeTopology(pvcs, lookups),
		nodeClaims:     nodeClaims,
		nodes:          nodes,
		pods:           pods,
		clusters:       clusters,
		daemonSets:     daemonSets,
		instanceTypes:  instanceTypes,
		nodeClasses:    instanceTypes.NodeClasses,

		nodePools:       nodePools,
		capacityQuotas:  capacityQuotas,
		recorder:        recorder,
		cm:              pretty.NewChangeMonitor(),
		clock:           clock,
		devices:         devices,
		virtualPodCache: virtualPodCache,
		predictionStore: predictionStore,
		lookup:          lookups,
		pdbs:            pdbs,
		capacityBuffers: capacityBuffers,
		resourceSlices:  resourceSlices,
		nomination:      nodeclaim.NewNomination(nodeClaims.Reader, clock, nodeClaimWriters.Nominated),
		bufferPods:      nodeclaim.NewBufferPods(nodeClaims.Reader, nodeClaimWriters.BufferPods),
		podScheduling:   clusterpod.NewScheduling(clock, podWriters.Scheduling, podWriters.Placement),
		launches:        launches,
		usage:           launches.Usage,
		quotas:          launches.Quotas,
	}
	return p
}

func (p *Provisioner) Trigger(uid types.UID) {
	p.batcher.Trigger(uid)
}

// TriggerReconcile wakes the provisioner without associating the trigger with a
// specific object.
func (p *Provisioner) TriggerReconcile() {
	p.batcher.TriggerNow()
}

// InstanceTypes are what the provisioner reads each NodePool's instance types from.
func (p *Provisioner) InstanceTypes() *instancetype.Stores {
	return p.instanceTypes
}

func (p *Provisioner) Name() string {
	return "provisioner"
}

// Register wakes the provisioner on its sources.
func (p *Provisioner) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(p.Name()).
		WatchesRawSource(singleton.Source()).
		// A trigger, from a pod or a CapacityBuffer, wakes the provisioner to batch it, unless it's awaiting: the pass
		// the wait's end wakes schedules every pending pod.
		WatchesRawSource(p.batcher.Source(p.awaiting.Load)).
		WatchesRawSource(p.wakes()).
		WatchesRawSource(p.capacityWakes()).
		Complete(singleton.AsReconciler(p))
}

// wakes are the sources the provisioner wakes on at once, besides its batcher's Source: the cluster's LaunchedSource,
// once the counts NodeClaimsLaunched reads hold a change of it, which ends the wait on NodeClaimsLaunched; and the
// NodeClasses' generations and the generations the feed published and attempted, which end the wait on pending
// instance types. It folds into the singleton's one request.
func (p *Provisioner) wakes() source.SyncingSource {
	return karpenterstate.WakeSource(nil, cluster.LaunchedSource(p.clusters), nodeclass.Source(p.nodeClasses, nodeclass.FeedInputs))
}

// capacityWakePeriod is the shortest time between two of capacityWakes' wakes. The feed publishes a NodeClass's
// instance types entry by entry, so a republish changes an offering's terms or an instance type's shape on each of
// hundreds, and each would run its own pass, which finds nothing to do unless a pod is pending. A second is the
// batcher's idle duration's default, so a pending pod's pass starts no later than its batch would close.
const capacityWakePeriod = time.Second

// capacityWakes are the offerings' terms and the instance types' shapes, which can make a pending pod schedulable, and
// which count, so that the pass they wake triggers a batch while a pod is pending, coalesced to one wake a
// capacityWakePeriod on the real clock: the first change after a quiet period wakes the provisioner at once, and the changes within a period
// of it wake it once more, as the period ends. They fold into the singleton's one request, which wakes keeps apart,
// so that a republish never delays the wake that ends a wait.
func (p *Provisioner) capacityWakes() source.SyncingSource {
	return utilscontroller.Coalesce(karpenterstate.WakeSource(func() { p.capacityChanged.Store(true) },
		p.instanceTypes.Offerings.Source(instancetype.Terms(p.instanceTypes.Offerings.Reader)), p.instanceTypes.InstanceTypes.Source(instancetype.Shapes(p.instanceTypes.InstanceTypes.Reader))), capacityWakePeriod, clock.RealClock{})
}

func (p *Provisioner) Reconcile(ctx context.Context) (result reconciler.Result, err error) {
	ctx = injection.WithControllerName(ctx, p.Name())

	// Batch pods, unless the last pass batched them and waited. A pass with no trigger pending, woken by a source with
	// nothing to batch, returns: the next trigger wakes the provisioner through the batcher's Source. One woken by the
	// instance types or offerings changing while a pod is pending triggers a batch for it first.
	if !p.awaiting.Load() {
		if triggered := p.batcher.Wait(ctx); !triggered {
			if p.capacityChanged.Swap(false) && p.podsPending() {
				p.batcher.TriggerNow()
			}
			return reconciler.Result{}, nil
		}
	}
	// A NodeClaim that's launching isn't a node in cluster state yet, so scheduling now would schedule pods off a smaller
	// subset of nodes than actually exist, and provision for them again. The cluster's counts wake the provisioner once
	// they launch, and that pass schedules the batch this one consumed.
	if !cluster.NodeClaimsLaunched(p.clusters) {
		p.awaiting.Store(true)
		return reconciler.Result{}, nil
	}
	// A NodePool whose NodeClass's instance types are pending would be left out of the pass. The NodeClasses wake the
	// provisioner once the feed publishes them or fails to, and that pass schedules the batch this one consumed.
	awaiting := p.awaitingInstanceTypes(ctx)
	if awaiting {
		p.awaiting.Store(true)
		return reconciler.Result{}, nil
	}
	// The pass that ends a wait schedules every pending pod, which covers the triggers armed while it waited, so it
	// drains them rather than leave one for the next pass to batch. It drains after it stops awaiting, so that a trigger
	// either wakes the provisioner or is drained. It runs in place of the batch window it doesn't wait out, so the
	// triggers that window would have batched, such as the rest of a wave of pod requeues that straddles the launch,
	// are absorbed into it rather than start a pass that awaits the NodeClaims this one launches.
	if p.awaiting.Swap(false) {
		defer p.batcher.Drain(ctx, p.pendingPodUIDs()...)()
	}
	// Schedule pods to potential nodes, exit if nothing to do
	results, err := p.Schedule(ctx)
	if err != nil {
		return reconciler.Result{}, err
	}
	// Update CapacityBuffer state. Two things happen here:
	// 1. Patch the Provisioning condition on each buffer (FitsExistingCapacity vs RequiresNewCapacity).
	// 2. Update cluster.bufferPodCounts so the emptiness disruption path knows
	//    which nodes host buffer capacity and should not be deleted as "empty".
	//    Consolidation does NOT use this — it naturally accounts for buffer pods
	//    because GetPendingPods injects them into the simulation's pending set.
	if options.FromContext(ctx).FeatureGates.CapacityBuffer {
		if err := p.updateBufferProvisioningStatus(ctx, results); err != nil {
			log.FromContext(ctx).Error(err, "updating CapacityBuffer provisioning status")
		}
		p.bufferPods.Replace(bufferPodCountsFromResults(results))
	}
	// The next trigger wakes the next pass.
	if len(results.NewNodeClaims) == 0 {
		return reconciler.Result{}, nil
	}
	if _, err = p.CreateNodeClaims(ctx, results.NewNodeClaims, WithReason(metrics.ProvisionedReason), RecordPodNomination); err != nil {
		return reconciler.Result{}, err
	}
	return reconciler.Result{}, nil
}

// schedulableNodePools returns the NodePools the provisioner schedules to: the managed ones that aren't static, are
// ready, and aren't being deleted. logNotReady logs each it ignores for not being ready. They're the NodePool store's
// own objects, which the scheduler only reads: a NodeClaim template copies what it takes of its NodePool.
func (p *Provisioner) schedulableNodePools(ctx context.Context, logNotReady bool) []*v1.NodePool {
	return lo.Filter(nodepoolutils.ManagedFrom(p.nodePools.Reader, p.cloudProvider), func(np *v1.NodePool, _ int) bool {
		if nodepoolutils.IsStatic(np) {
			return false
		}
		if !np.StatusConditions(status.WithObservedOnly()).IsTrue(status.ConditionReady) {
			if logNotReady {
				log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).Error(nil, "ignoring nodepool, not ready")
			}
			return false
		}
		return np.DeletionTimestamp.IsZero()
	})
}

// awaitingInstanceTypes returns whether a NodePool the provisioner schedules to has a NodeClass whose instance types
// are pending: the feed hasn't asked the provider about its current generation yet. Scheduling now would decide
// without that NodePool, such as on a lower weight one, so the pass waits, and the NodeClasses' source wakes it once
// the feed publishes the NodeClass or fails to.
func (p *Provisioner) awaitingInstanceTypes(ctx context.Context) bool {
	nodePools := p.schedulableNodePools(ctx, false)
	np, pending := instancetype.Pending(p.instanceTypes, nodePools)
	if pending {
		log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).V(1).Info("waiting for the nodepool's instance types")
	}
	return pending
}

// CreateNodeClaims launches nodes passed into the function in parallel. It returns a slice of the successfully created node
// names as well as a multierr of any errors that occurred while launching nodes
func (p *Provisioner) CreateNodeClaims(ctx context.Context, nodeClaims []*scheduler.NodeClaim, opts ...option.Function[LaunchOptions]) ([]string, error) {
	// Create capacity and bind pods
	errs := make([]error, len(nodeClaims))
	nodeClaimNames := make([]string, len(nodeClaims))
	attempted := make([]bool, len(nodeClaims))
	workqueue.ParallelizeUntil(ctx, len(nodeClaims), len(nodeClaims), func(i int) {
		attempted[i] = true
		// create a new context to avoid a data race on the ctx variable
		name, err := p.Create(ctx, nodeClaims[i], opts...)
		if err != nil {
			errs[i] = fmt.Errorf("creating node claim, %w", err)
		} else {
			nodeClaimNames[i] = name
		}
		// A created NodeClaim's permit lasts until the NodeClaim counts in its place, which replaces it. A create that
		// failed surrenders it, unless it may have succeeded anyway, which leaves it to expire.
		if permit := nodeClaims[i].Permit; permit != nil && err != nil && !ambiguous(err) {
			permit.Surrender()
		}
	})
	// ParallelizeUntil skips the NodeClaims it hadn't started once ctx is done, so they were never created.
	for i, nodeClaim := range nodeClaims {
		if attempted[i] {
			continue
		}
		errs[i] = fmt.Errorf("creating node claim, %w", context.Cause(ctx))
		if nodeClaim.Permit != nil {
			nodeClaim.Permit.Surrender()
		}
	}
	return nodeClaimNames, multierr.Combine(errs...)
}

func (p *Provisioner) GetPendingPods(ctx context.Context) []*corev1.Pod {
	// filter for provisionable pods first, so we don't check for validity/PVCs on pods we won't provision anyway
	// (e.g. those owned by daemonsets)
	pods := p.provisionablePods()
	rejectedPods, pods := lo.FilterReject(pods, func(po *corev1.Pod, _ int) bool {
		if err := p.Validate(ctx, po); err != nil {
			// Mark in memory that this pod is unschedulable
			p.podScheduling.MarkDecisions(map[*corev1.Pod]error{po: fmt.Errorf("ignoring pod, %w", err)}, nil, nil)
			log.FromContext(ctx).WithValues("Pod", klog.KObj(po)).V(1).Info("ignoring pod", "error", err)
			// Don't create pod events for pods that are specifically avoiding scheduling to Karpenter-managed capacity
			if !errors.Is(err, KarpenterManagedLabelDoesNotExistError) {
				p.recorder.Publish(scheduler.PodFailedToScheduleEvent(po, err))
			}
			return true
		}
		return false
	})
	scheduler.IgnoredPodCount.Set(float64(len(rejectedPods)), nil)
	p.consolidationWarnings(ctx, pods)
	// Inject CapacityBuffer virtual pods AFTER the Validate filter so we don't
	// run PVC topology checks on synthetic pods or pollute cluster state with
	// their "decisions". Gated by the feature flag.
	if options.FromContext(ctx).FeatureGates.CapacityBuffer {
		pods = append(pods, p.virtualPodCache.GetAll(ctx)...)
	}
	return pods
}

// podsPending returns whether a pod waits for the provisioner, as provisionablePods reads them, without copying any.
func (p *Provisioner) podsPending() bool {
	for range clusterpod.Provisionable(p.pods.Reader) {
		return true
	}
	return false
}

// pendingPodUIDs returns the UID of each pod that waits for the provisioner, as provisionablePods reads them.
func (p *Provisioner) pendingPodUIDs() []types.UID {
	var uids []types.UID
	for _, e := range clusterpod.Provisionable(p.pods.Reader) {
		uids = append(uids, e.Object.UID)
	}
	return uids
}

// provisionablePods returns a copy of each provisionable pod the pod store holds, read in O(pending)
// (clusterpod.Provisionable), so that every pod the provisioner decides about has an entry to hold the decision. The
// scheduler relaxes a pod's preferences in place, so it gets a copy, never the store's object.
func (p *Provisioner) provisionablePods() []*corev1.Pod {
	var pods []*corev1.Pod
	for _, e := range clusterpod.Provisionable(p.pods.Reader) {
		pods = append(pods, e.Object.DeepCopy())
	}
	return pods
}

// consolidationWarnings potentially writes logs warning about possible unexpected interactions
// between scheduling constraints and consolidation
func (p *Provisioner) consolidationWarnings(ctx context.Context, pods []*corev1.Pod) {
	// We have pending pods that have preferred anti-affinity or topology spread constraints.  These can interact
	// unexpectedly with consolidation, so we warn once per hour when we see these pods.
	antiAffinityPods := lo.FilterMap(pods, func(po *corev1.Pod, _ int) (client.ObjectKey, bool) {
		if po.Spec.Affinity != nil && po.Spec.Affinity.PodAntiAffinity != nil {
			if len(po.Spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) != 0 && options.FromContext(ctx).PreferencePolicy != options.PreferencePolicyIgnore {
				if p.cm.HasChanged(string(po.UID), "pod-antiaffinity") {
					return client.ObjectKeyFromObject(po), true
				}
			}
		}
		return client.ObjectKey{}, false
	})
	topologySpreadPods := lo.FilterMap(pods, func(po *corev1.Pod, _ int) (client.ObjectKey, bool) {
		for _, tsc := range po.Spec.TopologySpreadConstraints {
			if tsc.WhenUnsatisfiable == corev1.ScheduleAnyway && options.FromContext(ctx).PreferencePolicy != options.PreferencePolicyIgnore {
				if p.cm.HasChanged(string(po.UID), "pod-topology-spread") {
					return client.ObjectKeyFromObject(po), true
				}
			}
		}
		return client.ObjectKey{}, false
	})
	// We reduce the amount of logging that we do per-pod by grouping log lines like this together
	if len(antiAffinityPods) > 0 {
		log.FromContext(ctx).WithValues("pods", pretty.Slice(antiAffinityPods, 10)).Info("pod(s) have a preferred Anti-Affinity which can prevent consolidation")
	}
	if len(topologySpreadPods) > 0 {
		log.FromContext(ctx).WithValues("pods", pretty.Slice(topologySpreadPods, 10)).Info("pod(s) have a preferred TopologySpreadConstraint which can prevent consolidation")
	}
}

var ErrNodePoolsNotFound = errors.New("no nodepools found")

func (p *Provisioner) NewScheduler(
	ctx context.Context,
	pods []*corev1.Pod,
	nodeViews []nodeclaim.NodeView,
	deletingPodUIDs sets.Set[types.UID],
	opts ...scheduler.Options,
) (*scheduler.Scheduler, error) {
	nodePools := p.schedulableNodePools(ctx, true)
	if len(nodePools) == 0 {
		return nil, ErrNodePoolsNotFound
	}

	// nodeTemplates generated from NodePools are ordered by weight
	// since they are stored within a slice and scheduling
	// will always attempt to schedule on the first nodeTemplate
	nodepoolutils.OrderByWeight(nodePools)

	instanceTypes := map[string][]*cloudprovider.InstanceType{}
	for _, np := range nodePools {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// A NodePool whose NodeClass's instance types failed to publish, or whose NodeClass doesn't exist, is skipped, so
		// that one broken NodeClass doesn't block every NodePool. The provisioner's pass waits out a pending one first
		// (awaitingInstanceTypes); a simulation that runs meanwhile skips it too.
		its, ok := instancetype.NodePool(p.instanceTypes, np)
		if !ok {
			log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).V(1).Info("skipping, awaiting its instance types")
			continue
		}
		if len(its) == 0 {
			log.FromContext(ctx).WithValues("NodePool", klog.KObj(np)).Info("skipping, no resolved instance types found")
			continue
		}
		instanceTypes[np.Name] = its
	}

	// Get volume topology requirements WITHOUT modifying pods.
	// Volume requirements are passed separately and added to nodeRequirements only.
	// Pods that fail volume topology lookup are excluded from scheduling.
	pods, volumeReqs, err := p.getVolumeTopologyRequirements(ctx, pods)
	if err != nil {
		return nil, fmt.Errorf("getting volume topology requirements, %w", err)
	}

	// Inject cluster-level default topology spread constraints (from --scheduler-config) into the scheduling-time pod
	// copies for any pod that declares none of its own, mirroring kube-scheduler's PodTopologySpread plugin. This is
	// done here, once at ingestion (before the first topology.Update), so all downstream machinery - TopologyGroup
	// synthesis, ScheduleAnyway relaxation, and consolidation - flows through the existing per-pod path with no new
	// logic. The injected constraints exist only on these scheduling-time copies and are never written back to the API
	// server.
	scheduler.NewDefaultTopologySpreadInjector(p.lookup).Inject(ctx, pods)

	// Calculate cluster topology, if a context error occurs, it is wrapped and returned
	stopTopologyTimer := metrics.Measure(scheduler.TopologyBuildDurationSeconds, map[string]string{scheduler.ControllerLabel: injection.GetControllerName(ctx)})
	topology, err := scheduler.NewTopology(ctx, p.lookup, p.nodes, p.pods.Reader, nodeViews, nodePools, instanceTypes, pods, opts...)
	stopTopologyTimer()
	if err != nil {
		return nil, fmt.Errorf("tracking topology counts, %w", err)
	}
	daemonSetPods := p.getDaemonSetPods()

	// Build the DRA device allocator for this scheduling loop. Slice/device gathering happens here (rather than in the
	// scheduler) so the same filtering can be reused by other schedulers, e.g. disruption. When DRA support is disabled,
	// the allocator is left nil and the scheduler short-circuits DRA pods.
	var allocator *dynamicresources.Allocator
	if !options.FromContext(ctx).IgnoreDRARequests {
		inClusterSlices := p.gatherResourceSlices(nodeViews)
		allocatedDevices := p.gatherAllocatedDevices(deletingPodUIDs)
		allocator = dynamicresources.NewAllocator(inClusterSlices, allocatedDevices, dynamicresources.BuildAttributeBindings(instanceTypes), p.lookup, deletingPodUIDs)
	}

	predictionStore := lo.Ternary(options.FromContext(ctx).FeatureGates.PredictionEnabled, p.predictionStore, nil)
	// Pass volumeReqs to scheduler - added to nodeRequirements for NodeClaim zone selection
	_, deleting := p.ExistingNodes()
	deletingNodeNames := sets.New[string]()
	for _, n := range deleting {
		if name := n.NodeName(); name != "" {
			deletingNodeNames.Insert(name)
		}
	}
	s := scheduler.NewScheduler(ctx, p.lookup, nodePools, deletingNodeNames, p.nodePools.Reader, p.capacityQuotas.Reader, nodeViews, topology, instanceTypes, daemonSetPods, p.recorder, p.clock, volumeReqs, allocator, deletingPodUIDs, predictionStore, opts...)
	// A scheduler built on a done ctx is partial.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s, nil
}

// ExistingNodes returns the nodes the scheduler schedules onto, active, and the nodes going away, whose pods
// reschedule, deleting: each launched NodeClaim's node, and each unmanaged Node, by whether it's deleting. A NodeClaim
// still launching has no capacity yet, so it's neither: a decision waits for it (NodeClaimsLaunched). A registering
// Node is represented by its NodeClaim, so it counts once. A node whose Node is being relinked (NodeView.Relinking) is
// neither, for the pass: its usage isn't known, so its capacity would read free. The views share cluster state's objects and usage; the
// scheduler copies what it adds simulated pods to.
func (p *Provisioner) ExistingNodes() (active, deleting []nodeclaim.NodeView) {
	for _, nc := range p.nodeClaims.List() {
		if !nodeclaim.Launched(nc) {
			continue
		}
		v := nodeclaim.ViewOfNodeClaim(nc, p.nodes)
		// A node whose Node is being relinked reads no usage, so its capacity would read free.
		if v.Relinking() {
			continue
		}
		if v.Deleting() {
			deleting = append(deleting, v)
		} else {
			active = append(active, v)
		}
	}
	for _, n := range node.UnmanagedNodes(p.nodes) {
		if v := nodeclaim.ViewOfNode(n); v.Deleting() {
			deleting = append(deleting, v)
		} else {
			active = append(active, v)
		}
	}

	return active, deleting
}

// CurrentlyReschedulablePods returns copies of the pods bound to the nodes, read from the pod store, that can
// reschedule now: those the PodDisruptionBudgets let go.
func (p *Provisioner) CurrentlyReschedulablePods(ctx context.Context, nodes ...nodeclaim.NodeView) ([]*corev1.Pod, error) {
	var pods []*corev1.Pod
	for _, n := range nodes {
		pods = append(pods, clusterpod.BoundTo(p.pods.Reader, n.NodeName())...)
	}
	if len(pods) == 0 {
		return nil, nil
	}
	pdbs, err := pdb.NewLimits(p.pdbs)
	if err != nil {
		return nil, fmt.Errorf("tracking PodDisruptionBudgets, %w", err)
	}
	// Copies, since the scheduler injects default topology spread constraints into the pods it schedules.
	return lo.FilterMap(pods, func(pod *corev1.Pod, _ int) (*corev1.Pod, bool) {
		return pod.DeepCopy(), pdbs.IsCurrentlyReschedulable(pod, p.clock, p.recorder)
	}), nil
}

// PDBs returns the PodDisruptionBudgets the provisioner reads, which disruption's simulations read too.
func (p *Provisioner) PDBs() clusterpdb.Reader { return p.pdbs }

func (p *Provisioner) Schedule(ctx context.Context) (scheduler.Results, error) {
	defer metrics.Measure(scheduler.DurationSeconds, map[string]string{scheduler.ControllerLabel: injection.GetControllerName(ctx)})()
	start := time.Now()

	// We collect the nodes with their used capacities before we get the list of pending pods. This ensures that
	// the node capacities we schedule against are always >= what the actual capacity is at any given instance. This
	// prevents over-provisioning at the cost of potentially under-provisioning which will self-heal during the next
	// scheduling loop when we launch a new node.  When this order is reversed, our node capacity may be reduced by pods
	// that have bound which we then provision new un-needed capacity for.
	// -------
	// We don't consider the nodes that are Deleting since this capacity shouldn't be considered
	// as persistent capacity for the cluster (since it will soon be removed). Additionally, we are scheduling for
	// the pods that are on these nodes so the deleting nodes' capacity can't be considered.
	active, deleting := p.ExistingNodes()

	// Get pods, exit if nothing to do
	pendingPods := p.GetPendingPods(ctx)

	// Get pods from nodes that are preparing for deletion
	// We do this after getting the pending pods so that we undershoot if pods are
	// actively migrating from a node that is being deleted
	// NOTE: The assumption is that these nodes are cordoned and no additional pods will schedule to them
	deletingNodePods, err := p.CurrentlyReschedulablePods(ctx, deleting...)
	if err != nil {
		return scheduler.Results{}, err
	}

	pods := append(pendingPods, deletingNodePods...)
	// nothing to schedule, so just return success
	if len(pods) == 0 {
		return scheduler.Results{}, nil
	}
	deletingPodUIDs := sets.New(lo.Map(deletingNodePods, func(p *corev1.Pod, _ int) types.UID { return p.UID })...)
	log.FromContext(ctx).V(1).WithValues("pending-pods", len(pendingPods), "deleting-pods", len(deletingNodePods)).Info("computing scheduling decision for provisionable pod(s)")

	opts := []scheduler.Options{
		scheduler.DisableReservedCapacityFallback,
		scheduler.NumConcurrentReconciles(int(math.Ceil(float64(options.FromContext(ctx).CPURequests) / 1000.0))),
		scheduler.MinValuesPolicy(options.FromContext(ctx).MinValuesPolicy),
	}
	if options.FromContext(ctx).PreferencePolicy == options.PreferencePolicyIgnore {
		opts = append(opts, scheduler.IgnorePreferences)
	}
	s, err := p.NewScheduler(
		ctx,
		pods,
		active,
		deletingPodUIDs,
		opts...,
	)
	if err != nil {
		if errors.Is(err, ErrNodePoolsNotFound) {
			log.FromContext(ctx).Info("no dynamic nodepools found")
			p.podScheduling.MarkDecisions(lo.SliceToMap(pods, func(p *corev1.Pod) (*corev1.Pod, error) {
				return p, fmt.Errorf("no dynamic nodepools found")
			}), nil, nil)
			return scheduler.Results{}, nil
		}
		return scheduler.Results{}, fmt.Errorf("creating scheduler, %w", err)
	}

	// Timeout the Solve() method after 1m to ensure that we move faster through provisioning
	timeoutCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	results, err := s.Solve(timeoutCtx, pods)
	// context errors are ignored because we want to finish provisioning for what has already been scheduled
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return scheduler.Results{}, err
	}
	results = results.TruncateInstanceTypes(ctx, scheduler.MaxInstanceTypes)
	reservedOfferingErrors := results.ReservedOfferingErrors()
	if len(reservedOfferingErrors) != 0 {
		log.FromContext(ctx).V(1).WithValues(
			"Pods", pretty.Slice(lo.Map(lo.Keys(reservedOfferingErrors), func(p *corev1.Pod, _ int) string {
				return klog.KRef(p.Namespace, p.Name).String()
			}), 5),
		).Info("deferring scheduling decision for provisionable pod(s) to future simulation due to limited reserved offering capacity")
	}
	scheduler.UnschedulablePodsCount.Set(
		// A reserved offering error doesn't indicate a pod is unschedulable, just that the scheduling decision was deferred.
		float64(len(results.PodErrors)-len(reservedOfferingErrors)),
		map[string]string{
			scheduler.ControllerLabel: injection.GetControllerName(ctx),
		},
	)
	if len(results.NewNodeClaims) > 0 {
		log.FromContext(ctx).WithValues(
			"Pods", pretty.Slice(lo.Map(pods, func(p *corev1.Pod, _ int) string {
				return klog.KObj(p).String()
			}), 5),
			"duration", time.Since(start),
		).Info("found provisionable pod(s)")
	}
	// Mark in memory when these pods were marked as schedulable or when we made a decision on the pods.
	// Virtual buffer pods are excluded — they never exist in etcd, so their entries would never be
	// cleaned up and would leak memory when buffers are deleted or scaled down.
	p.podScheduling.MarkDecisions(
		filterVirtualPodErrors(results.PodErrors),
		filterVirtualPodMapping(results.NodePoolToPodMapping()),
		// Only passing existing nodes here and not new nodeClaims because
		// these nodeClaims don't have a name until they are created
		filterVirtualPodMapping(results.ExistingNodeToPodMapping()))
	results.Record(ctx, p.recorder, p.nomination)
	return results, nil
}

// RecordResults publishes the results' events and nominates the existing nodes they place pods on, for a caller that
// schedules with the provisioner, such as the disruption queue for a command's replacements. The provisioner holds the
// nominations' handle.
func (p *Provisioner) RecordResults(ctx context.Context, recorder events.Recorder, results scheduler.Results) {
	results.Record(ctx, recorder, p.nomination)
}

// nodePool returns the store's NodePool by name, which the caller only reads, or a NotFound error when the store
// doesn't hold it.
func (p *Provisioner) nodePool(name string) (*v1.NodePool, error) {
	e, ok := p.nodePools.Get(name)
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: apis.Group, Resource: "nodepools"}, name)
	}
	return e.Object, nil
}

func (p *Provisioner) Create(ctx context.Context, n *scheduler.NodeClaim, opts ...option.Function[LaunchOptions]) (string, error) {
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues("NodePool", klog.KRef("", n.NodePoolName)))
	options := option.Resolve(opts...)
	latest, err := p.nodePool(n.NodePoolName)
	if err != nil {
		return "", notCreatedError{fmt.Errorf("getting nodepool, %w", err)}
	}
	// The NodeClaim is named before any permit is requested for it, so that its permits name the NodeClaim.
	n.EnsureName()
	// Request permits against the NodePool's limits unless the caller already has, as the disruption queue does before
	// it marks its candidates. The caller surrenders the permits with the NodeClaim's others if the create fails.
	if !n.LimitsPermitted {
		permits, err := p.requestLimitPermits(ctx, latest, n, nil)
		if err != nil {
			return "", notCreatedError{err}
		}
		n.LimitsPermitted = true
		for _, r := range permits {
			n.AddPermit(r)
		}
	}
	nodeClaim := n.ToNodeClaim()

	if err := p.kubeClient.Create(ctx, nodeClaim); err != nil {
		// A name another NodeClaim has is a definite failure, which surrenders this one's permits; the next round
		// names its NodeClaims anew.
		if apierrors.IsAlreadyExists(err) {
			return "", serrors.Wrap(fmt.Errorf("naming nodeclaim, %w", err), "NodeClaim", klog.KObj(nodeClaim))
		}
		return "", err
	}

	// The NodeClaim's limit permits last until its launch times out, from its creation as the API server recorded it.
	p.launches.Hold(nodeClaim, nodeclaim.MaxCapacity(n.InstanceTypeOptions), capacityquota.LaunchRequirements(n.Requirements, n.InstanceTypeOptions))

	// Update pod to nodeClaim mapping for newly created nodeClaims.
	p.podScheduling.MapToNodeClaims(map[string][]*corev1.Pod{nodeClaim.Name: n.Pods})

	instanceTypeRequirement, _ := lo.Find(nodeClaim.Spec.Requirements, func(req v1.NodeSelectorRequirementWithMinValues) bool {
		return req.Key == corev1.LabelInstanceTypeStable
	})

	log.FromContext(ctx).WithValues("NodeClaim", klog.KObj(nodeClaim), "requests", nodeClaim.Spec.Resources.Requests, "instance-types", instanceTypeList(instanceTypeRequirement.Values)).
		Info("created nodeclaim")

	if val, ok := nodeClaim.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]; ok {
		metrics.NodeClaimsCreatedTotal.Inc(map[string]string{
			metrics.ReasonLabel:           options.Reason,
			metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.MinValuesRelaxedLabel: val,
		})
	} else {
		// If annotation is missing for any reason, assume that min values wasn't relaxed.
		metrics.NodeClaimsCreatedTotal.Inc(map[string]string{
			metrics.ReasonLabel:           options.Reason,
			metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
			metrics.MinValuesRelaxedLabel: "false",
		})
	}
	if option.Resolve(opts...).RecordPodNomination {
		for _, pod := range n.Pods {
			p.recorder.Publish(scheduler.NominatePodEvent(pod, nil, nodeClaim))
		}
	}
	return nodeClaim.Name, nil
}

func instanceTypeList(names []string) string {
	var itSb strings.Builder
	for i, name := range names {
		// print the first 5 instance types only (indices 0-4)
		if i > 4 {
			lo.Must(fmt.Fprintf(&itSb, " and %d other(s)", len(names)-i))
			break
		} else if i > 0 {
			lo.Must(fmt.Fprint(&itSb, ", "))
		}
		lo.Must(fmt.Fprint(&itSb, name))
	}
	return itSb.String()
}

// getDaemonSetPods returns a pod for each DaemonSet the store holds: a copy of its newest pod, or a pod built from a
// copy of its template, which PodForDaemonSet changes. The DaemonSets are the store's own, read-only.
func (p *Provisioner) getDaemonSetPods() []*corev1.Pod {
	var pods []*corev1.Pod
	for _, e := range p.daemonSets.List() {
		d := e.Object
		pod := daemonset.Pod(p.pods.Reader, e)
		if pod == nil {
			pod = daemonsetutils.PodForDaemonSet(d.DeepCopy())
		}
		// Replacing retrieved pod affinity with daemonset pod template required node affinity since this is overridden
		// by the daemonset controller during pod creation
		// https://github.com/kubernetes/kubernetes/blob/c5cf0ac1889f55ab51749798bec684aed876709d/pkg/controller/daemon/util/daemonset_util.go#L176
		if d.Spec.Template.Spec.Affinity != nil && d.Spec.Template.Spec.Affinity.NodeAffinity != nil && d.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			if pod.Spec.Affinity == nil {
				pod.Spec.Affinity = &corev1.Affinity{}
			}
			if pod.Spec.Affinity.NodeAffinity == nil {
				pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
			}
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = d.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		}
		pods = append(pods, pod)
	}
	return pods
}

func (p *Provisioner) Validate(ctx context.Context, pod *corev1.Pod) error {
	return multierr.Combine(
		validateKarpenterManagedLabelCanExist(pod),
		validateNodeSelector(ctx, pod),
		validateAffinity(ctx, pod),
		p.volumeTopology.ValidatePersistentVolumeClaims(ctx, pod),
	)
}

var KarpenterManagedLabelDoesNotExistError = serrors.Wrap(fmt.Errorf("configured to not run on a Karpenter provisioned node"), "requirement", fmt.Sprintf("%s %s", v1.NodePoolLabelKey, corev1.NodeSelectorOpDoesNotExist))

// validateKarpenterManagedLabelCanExist provides a more clear error message in the event of scheduling a pod that specifically doesn't
// want to run on a Karpenter node (e.g. a Karpenter controller replica).
func validateKarpenterManagedLabelCanExist(p *corev1.Pod) error {
	for _, req := range scheduling.NewPodRequirements(p) {
		if req.Key == v1.NodePoolLabelKey && req.Operator() == corev1.NodeSelectorOpDoesNotExist {
			return KarpenterManagedLabelDoesNotExistError
		}
	}
	return nil
}

// getVolumeTopologyRequirements collects volume topology requirements for each pod
// WITHOUT modifying the pods. These requirements will be added to nodeRequirements
// (for NodeClaim zone selection) but NOT to pod affinities (for correct TSC counting).
func (p *Provisioner) getVolumeTopologyRequirements(ctx context.Context, pods []*corev1.Pod) ([]*corev1.Pod, map[types.UID][]scheduling.Requirements, error) {
	var schedulablePods []*corev1.Pod
	volumeReqs := make(map[types.UID][]scheduling.Requirements)
	for _, pod := range pods {
		reqs, err := p.volumeTopology.GetRequirements(ctx, pod)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, nil, err
			}
			log.FromContext(ctx).WithValues("Pod", klog.KObj(pod)).Error(err, "failed getting volume topology requirements")
			continue
		}
		if len(reqs) > 0 {
			volumeReqs[pod.UID] = reqs
		}
		schedulablePods = append(schedulablePods, pod)
	}
	return schedulablePods, volumeReqs, nil
}

func validateNodeSelector(ctx context.Context, p *corev1.Pod) (errs error) {
	terms := lo.MapToSlice(p.Spec.NodeSelector, func(k string, v string) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{
			MatchExpressions: []corev1.NodeSelectorRequirement{
				{
					Key:      k,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{v},
				},
			},
		}
	})
	for _, term := range terms {
		errs = multierr.Append(errs, validateNodeSelectorTerm(ctx, term))
	}
	return errs
}

func validateAffinity(ctx context.Context, p *corev1.Pod) (errs error) {
	if p.Spec.Affinity == nil {
		return nil
	}
	if p.Spec.Affinity.NodeAffinity != nil {
		if p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				errs = multierr.Append(errs, validateNodeSelectorTerm(ctx, term))
			}
		}
	}
	return errs
}

func validateNodeSelectorTerm(ctx context.Context, term corev1.NodeSelectorTerm) (errs error) {
	if term.MatchFields != nil {
		errs = multierr.Append(errs, fmt.Errorf("node selector term with matchFields is not supported"))
	}
	if term.MatchExpressions != nil {
		for _, requirement := range term.MatchExpressions {
			errs = multierr.Append(errs, v1.ValidateRequirement(ctx,
				v1.NodeSelectorRequirementWithMinValues{
					Key:      requirement.Key,
					Operator: requirement.Operator,
					Values:   requirement.Values,
				}))
		}
	}
	return errs
}

// notCreatedError is an error Create returns before it sends the NodeClaim to the API server, so no NodeClaim exists
// whatever the error, even a timeout.
type notCreatedError struct{ error }

func (e notCreatedError) Unwrap() error { return e.error }

// ambiguous returns whether a create that returned err may have succeeded: one that wasn't sent, or that the API
// server refused (utilscontroller.Refused), didn't.
func ambiguous(err error) bool {
	return !errors.As(err, &notCreatedError{}) && !utilscontroller.Refused(err)
}
