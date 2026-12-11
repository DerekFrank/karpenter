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

package controllers

import (
	"context"
	"fmt"
	"reflect"

	"sigs.k8s.io/karpenter/pkg/controllers/capacityquota"

	"github.com/awslabs/operatorpkg/controller"
	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/status"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	corev1 "k8s.io/api/core/v1"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/capacitybuffer"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	metricsnode "sigs.k8s.io/karpenter/pkg/controllers/metrics/node"
	metricsnodepool "sigs.k8s.io/karpenter/pkg/controllers/metrics/nodepool"
	metricspod "sigs.k8s.io/karpenter/pkg/controllers/metrics/pod"
	nodehydration "sigs.k8s.io/karpenter/pkg/controllers/node/hydration"
	"sigs.k8s.io/karpenter/pkg/controllers/node/legacyrepair"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	nodeclaimconsistency "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/consistency"
	nodeclaimdisruption "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/expiration"
	nodeclaimgarbagecollection "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/garbagecollection"
	nodeclaimhydration "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/hydration"
	nodeclaimlifecycle "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/lifecycle"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/podevents"
	nodeclaimreboot "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/reboot"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeoverlay"
	nodepoolcounter "sigs.k8s.io/karpenter/pkg/controllers/nodepool/counter"
	nodepoolhash "sigs.k8s.io/karpenter/pkg/controllers/nodepool/hash"
	nodepoolreadiness "sigs.k8s.io/karpenter/pkg/controllers/nodepool/readiness"
	nodepoolregistrationhealth "sigs.k8s.io/karpenter/pkg/controllers/nodepool/registrationhealth"
	nodepoolvalidation "sigs.k8s.io/karpenter/pkg/controllers/nodepool/validation"
	"sigs.k8s.io/karpenter/pkg/controllers/pod/deletioncost"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"

	staticdeprovisioning "sigs.k8s.io/karpenter/pkg/controllers/static/deprovisioning"
	staticprovisioning "sigs.k8s.io/karpenter/pkg/controllers/static/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/vpa"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

type ControllerOptions struct {
	registrationHooks []cloudprovider.NodeLifecycleHook
}

// WithRegistrationHook registers a hook that blocks Karpenter from marking a node as registered
// until the hook's preconditions are satisfied. This is useful when a cloud provider needs to
// apply well-known labels asynchronously after instance launch (e.g., capacity reservation labels
// used by topology spread constraints).
func WithRegistrationHook(hook cloudprovider.NodeLifecycleHook) option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.registrationHooks = append(o.registrationHooks, hook)
	}
}

// NewControllers returns Karpenter's controllers, which read the cluster's state from s. The caller builds s with
// cluster.New, starts its stores and hydrators with s.RegisterHydrators, and registers the controllers with
// s.RegisterControllers, which holds them until s is hydrated.
func NewControllers(
	ctx context.Context,
	mgr manager.Manager,
	clock clock.Clock,
	kubeClient client.Client,
	recorder events.Recorder,
	cloudProvider cloudprovider.CloudProvider,
	s cluster.State,
	opts ...option.Function[ControllerOptions],
) []controller.Controller {
	o := option.Resolve(opts...)
	p := provisioning.NewProvisioner(kubeClient, recorder, cloudProvider, s.NodeClaims, s.Nodes.Reader, s.Pods, s.Cluster.Reader, s.DaemonSets.Reader,
		s.InstanceTypes, s.NodePools, s.CapacityQuotas, clock, s.Devices, s.VirtualPods, s.Predictions, s.Lookup, s.PDBs.Reader, s.CapacityBuffers.Reader, s.ResourceSlices.Reader, s.PVCs.Reader)
	evictionQueue := terminator.NewQueue(clock, kubeClient, recorder, s.NodeClaims.Reader, s.Nodes.Reader, s.Pods.Reader)
	disruptionQueue := disruption.NewQueue(kubeClient, recorder, s.NodeClaims, s.Nodes.Reader, s.NodePools, clock, p, s.Replicas,
		disruption.NewDriftBackoff(clock, s.NodePools.Reader))
	controllers := []controller.Controller{
		p, evictionQueue, disruptionQueue,
		disruption.NewController(ctx, clock, kubeClient, p, cloudProvider, recorder, s.NodeClaims, s.Nodes, s.Cluster.Reader, s.Pods.Reader, s.InstanceTypes, s.RepairPolicyMatcher, s.NodePools, disruptionQueue),
		provisioning.NewPodController(kubeClient, p),
		provisioning.NewNodeController(kubeClient, p, s.Nodes),
		nodepoolhash.NewController(kubeClient, cloudProvider, s.NodePools, s.NodeClaims.Reader),
		expiration.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.Pods.Reader),
		termination.NewController(clock, kubeClient, cloudProvider, terminator.NewTerminator(clock, kubeClient, s.Pods, evictionQueue, recorder), recorder, s.Nodes, s.Pods.Reader, s.NodeClaims, s.VolumeAttachments.Reader, s.Lookup),
		nodepoolreadiness.NewController(clock, kubeClient, cloudProvider, s.NodePools, s.NodeClasses),
		nodepoolregistrationhealth.NewController(clock, kubeClient, cloudProvider, s.NodePools, s.NodeClasses),
		nodepoolcounter.NewController(clock, kubeClient, cloudProvider, s.NodePools),
		nodepoolvalidation.NewController(clock, kubeClient, cloudProvider, s.NodePools),
		podevents.NewController(clock, kubeClient, cloudProvider, s.Pods, s.Nodes.Reader, s.NodeClaims),
		nodeclaimconsistency.NewController(clock, kubeClient, cloudProvider, recorder, s.NodeClaims, s.Nodes),
		nodeclaimlifecycle.NewController(clock, kubeClient, cloudProvider, recorder, s.Pods.Reader, s.NodeClaims.Reader, s.Nodes.Reader, s.NodePools, s.NodeClasses, o.registrationHooks, s.ResourceSlices.Reader),
		nodeclaimgarbagecollection.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.Nodes, s.Pods.Reader),
		nodeclaimdisruption.NewController(clock, kubeClient, cloudProvider, s.InstanceTypes, s.NodeClaims, s.NodePools, s.NodeClasses),
		nodeclaimhydration.NewController(kubeClient, cloudProvider, s.NodeClaims),
		nodehydration.NewController(kubeClient, cloudProvider, s.NodeClaims, s.Nodes.Reader),
	}

	if !options.FromContext(ctx).DisableClusterStateObservability {
		controllers = append(controllers,
			metricspod.NewController(s.Pods, s.Nodes),
			metricsnodepool.NewController(clock, s.NodePools, cloudProvider),
			metricsnode.NewController(s.NodeClaims, s.Nodes, s.Hydrated),
			status.NewController[*v1.NodeClaim](
				kubeClient,
				mgr.GetEventRecorderFor("karpenter"), //nolint:staticcheck // SA1019: will be replaced by mgr.GetEventRecorder once operatorpkg is updated
				status.WithHistogramBuckets(prometheus.ExponentialBuckets(0.5, 2, 15)), // 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192
				status.WithLabels(append(lo.Map(cloudProvider.GetSupportedNodeClasses(), func(obj status.Object, _ int) string { return v1.NodeClassLabelKey(object.GVK(obj).GroupKind()) }), v1.NodePoolLabelKey)...),
			),
			status.NewController[*v1.NodePool](
				kubeClient,
				mgr.GetEventRecorderFor("karpenter"), //nolint:staticcheck // SA1019: will be replaced by mgr.GetEventRecorder once operatorpkg is updated
				status.WithHistogramBuckets(prometheus.ExponentialBuckets(0.5, 2, 15)), // 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192
			),
			status.NewGenericObjectController[*corev1.Node](
				kubeClient,
				mgr.GetEventRecorderFor("karpenter"), //nolint:staticcheck // SA1019: will be replaced by mgr.GetEventRecorder once operatorpkg is updated
				status.WithHistogramBuckets(prometheus.ExponentialBuckets(0.5, 2, 15)), // 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192
				status.WithLabels(append(lo.Map(cloudProvider.GetSupportedNodeClasses(), func(obj status.Object, _ int) string { return v1.NodeClassLabelKey(object.GVK(obj).GroupKind()) }), v1.NodePoolLabelKey, v1.NodeInitializedLabelKey)...)),
		)
	}

	// The reboot controller only acts on NodeClaims with a committed reboot, so it always runs: a reboot already in flight
	// finishes even if node repair is disabled or the provider stops selecting reboot.
	controllers = append(controllers, nodeclaimreboot.NewController(clock, kubeClient, cloudProvider, terminator.NewTerminator(clock, kubeClient, s.Pods, evictionQueue, recorder), recorder, s.NodeClaims, s.Nodes))
	// The repair disruption method is registered in the disruption controller. --legacy-node-repair instead runs the
	// legacy node.health controller.
	if len(cloudProvider.RepairPolicies()) != 0 && options.FromContext(ctx).FeatureGates.NodeRepair && options.FromContext(ctx).LegacyNodeRepair {
		controllers = append(controllers, legacyrepair.NewController(kubeClient, cloudProvider, s.Nodes, s.NodeClaims, s.Pods.Reader, s.NodePools.Reader, s.Cluster.Reader, s.NodePoolsUnhealthy, s.ClusterUnhealthy, clock, recorder))
	}
	// Cluster state enforces each CapacityQuota it holds, which it follows only with the CapacityQuota feature gate; the
	// quota status controller reports whether each one's selector is valid.
	if options.FromContext(ctx).FeatureGates.CapacityQuota {
		controllers = append(controllers, capacityquota.NewController(clock, kubeClient, s.CapacityQuotas))
	}
	if options.FromContext(ctx).FeatureGates.StaticCapacity {
		controllers = append(controllers, staticprovisioning.NewController(cloudProvider, s.NodeClaims, s.NodePools, s.Replicas, p))
		controllers = append(controllers, staticdeprovisioning.NewController(kubeClient, s.NodePools, s.NodeClaims, s.Pods, cloudProvider, clock, recorder))
	}

	if options.FromContext(ctx).FeatureGates.NodeOverlay {
		controllers = append(controllers, nodeoverlay.NewController(clock, kubeClient, s.NodeOverlays))
	}

	if options.FromContext(ctx).FeatureGates.CapacityBuffer {
		controllers = append(controllers, capacitybuffer.NewController(kubeClient, p, s.VirtualPods, s.CapacityBuffers.Reader, s.Lookup))
		if !options.FromContext(ctx).DisableClusterStateObservability {
			// Emit the operator_capacitybuffer_status_condition_* metrics for CapacityBuffer.
			// A GenericObjectController reads status.conditions reflectively, so the
			// upstream CapacityBuffer type is used as-is without implementing operatorpkg's
			// status.Object interface or persisting a Karpenter-specific Ready condition.
			controllers = append(controllers,
				status.NewGenericObjectController[*autoscalingv1beta1.CapacityBuffer](
					kubeClient,
					mgr.GetEventRecorderFor("karpenter"), //nolint:staticcheck // SA1019: will be replaced by mgr.GetEventRecorder once operatorpkg is updated
					status.WithHistogramBuckets(prometheus.ExponentialBuckets(0.5, 2, 15)), // 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192
				),
			)
		}
	}

	// The VPA prediction feed, which State.RegisterHydrators registers, records the events it decides on on the prediction store.
	if options.FromContext(ctx).FeatureGates.PredictionEnabled && s.Predictions != nil {
		controllers = append(controllers, vpa.NewController(s.Predictions, recorder))
	}
	if options.FromContext(ctx).FeatureGates.PodDeletionCostManagement {
		deletionCostQueue := deletioncost.NewQueue(kubeClient, s.Pods.Reader)
		controllers = append(controllers,
			deletionCostQueue,
			deletioncost.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.Pods.Reader, s.PDBs.Reader, s.NodePools, s.InstanceTypes, deletionCostQueue),
		)
	}
	return lo.Map(controllers, func(c controller.Controller, _ int) controller.Controller {
		// operatorpkg's status controllers watch their kind through the manager's informers, and the capacity buffer
		// controller its PodTemplates and workloads, which no store holds: they keep the manager.
		if _, ok := c.(*capacitybuffer.Controller); ok || reflect.TypeOf(c).Elem().PkgPath() == "github.com/awslabs/operatorpkg/status" {
			return c
		}
		return readless{c}
	})
}

// readless is a controller that registers with a manager that hands out nothing that reads the API server: a
// controller reads cluster state's Readers and wakes from a store's Source, and writes through writer.Client.
type readless struct{ controller.Controller }

func (r readless) Register(ctx context.Context, m manager.Manager) error {
	defer func() {
		if p := recover(); p != nil {
			panic(fmt.Sprintf("%T: %v", r.Controller, p))
		}
	}()
	return r.Controller.Register(ctx, readlessManager{m})
}

// readlessManager is a manager whose GetClient, GetAPIReader, GetCache and GetFieldIndexer panic, and with GetCache a
// builder's For, Owns and Watches, which watch through the manager's informers. The suite registers every controller,
// with every feature gate on, through it.
type readlessManager struct{ manager.Manager }

func (readlessManager) GetClient() client.Client {
	panic("a controller asked the manager for a client: read cluster state's Readers, and write through writer.Client")
}

func (readlessManager) GetAPIReader() client.Reader {
	panic("a controller asked the manager for an API reader: read cluster state's Readers")
}

func (readlessManager) GetCache() cache.Cache {
	panic("a controller asked the manager for its cache, as a builder's For, Owns and Watches do: wake from a store's Source with WatchesRawSource")
}

func (readlessManager) GetFieldIndexer() client.FieldIndexer {
	panic("a controller asked the manager for a field indexer: index a store with an Index")
}
