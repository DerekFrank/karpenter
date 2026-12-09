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

	"sigs.k8s.io/karpenter/pkg/controllers/capacityquota"

	"github.com/awslabs/operatorpkg/controller"
	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/status"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/lo"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster/virtualpods"

	corev1 "k8s.io/api/core/v1"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	clusternodeoverlay "sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/controllers/capacitybuffer"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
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

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	staticdeprovisioning "sigs.k8s.io/karpenter/pkg/controllers/static/deprovisioning"
	staticprovisioning "sigs.k8s.io/karpenter/pkg/controllers/static/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/vpa"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

type ControllerOptions struct {
	registrationHooks   []cloudprovider.NodeLifecycleHook
	enableVPAPrediction bool
}

// WithVPAPrediction enables the VPA prediction controller as the prediction source.
// When enabled alongside the PredictionEnabled feature gate, Karpenter uses VPA
// recommendations to size nodes during provisioning and disruption. With the gate
// enabled, a prediction source must be registered to mark the prediction store
// hydrated, or provisioning and disruption wait indefinitely. Only VPAs targeting
// built-in workloads (Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob,
// ReplicationController) are applied.
func WithVPAPrediction() option.Function[ControllerOptions] {
	return func(o *ControllerOptions) {
		o.enableVPAPrediction = true
	}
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
// cluster.New and starts its stores with s.Register.
func NewControllers(
	ctx context.Context,
	mgr manager.Manager,
	clock clock.Clock,
	kubeClient client.Client,
	recorder events.Recorder,
	cloudProvider cloudprovider.CloudProvider,
	s cluster.State,
	predictionStore *prediction.Store,
	opts ...option.Function[ControllerOptions],
) []controller.Controller {
	o := option.Resolve(opts...)
	deviceAllocationController := deviceallocation.NewController(kubeClient)
	virtualPodCache := virtualpods.NewVirtualPodCache(kubeClient)
	p := provisioning.NewProvisioner(kubeClient, recorder, cloudProvider, s.NodeClaims, s.Nodes, s.Pods, s.Cluster, s.PodsByNode, s.PodsByDaemonSet, s.DaemonSets, s.InstanceTypes, s.NodeClasses, s.NodePools, s.CapacityQuotas, clock,
		deviceAllocationController, virtualPodCache, predictionStore, s.Nomination, s.BufferPods, s.PodScheduling)
	evictionQueue := terminator.NewQueue(clock, kubeClient, recorder, s.NodeClaimsByProviderID)
	disruptionQueue := disruption.NewQueue(kubeClient, recorder, s.NodeClaims, clock, p, s.Deletion,
		disruption.NewDriftBackoff(clock, s.DriftBackoffs))
	controllers := []controller.Controller{
		p, evictionQueue, disruptionQueue,
		disruption.NewController(ctx, clock, kubeClient, p, cloudProvider, recorder, s.NodeClaims, s.Nodes, s.Cluster, s.PodsByNode, s.InstanceTypes, s.NodeClasses, s.RepairPolicyMatcher, s.NodePools, disruptionQueue),
		provisioning.NewPodController(kubeClient, p, s.PodScheduling),
		provisioning.NewNodeController(kubeClient, p, s.Nodes),
		nodepoolhash.NewController(kubeClient, cloudProvider),
		expiration.NewController(clock, kubeClient, cloudProvider),
		pvc.NewController(kubeClient, s.PVCs),
		termination.NewController(clock, kubeClient, cloudProvider, terminator.NewTerminator(clock, kubeClient, s.Pods, evictionQueue, recorder), recorder, s.Nodes, s.PodsByNode, s.NodeClaims, s.NodeClaimsByProviderID),
		nodepoolreadiness.NewController(clock, kubeClient, cloudProvider),
		nodepoolregistrationhealth.NewController(clock, kubeClient, cloudProvider, s.NodePools),
		nodepoolcounter.NewController(kubeClient, cloudProvider, s.NodePools),
		nodepoolvalidation.NewController(clock, kubeClient, cloudProvider),
		podevents.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.NodeClaimsByProviderID),
		nodeclaimconsistency.NewController(clock, kubeClient, cloudProvider, recorder, s.NodeClaimsByProviderID, s.Nodes, s.NodesByProviderID),
		nodeclaimlifecycle.NewController(clock, kubeClient, cloudProvider, recorder, s.PodsBySimulatedNodeClaim, s.NodeClaimsByProviderID, s.Registrations, o.registrationHooks),
		nodeclaimgarbagecollection.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.Nodes, s.NodesByProviderID),
		nodeclaimdisruption.NewController(clock, kubeClient, cloudProvider, s.InstanceTypes),
		instancetype.NewController(cloudProvider, s.NodeClasses, s.InstanceTypePublisher),
		nodeclaimhydration.NewController(kubeClient, cloudProvider),
		nodehydration.NewController(kubeClient, cloudProvider, s.NodeClaims),
	}

	if !options.FromContext(ctx).IgnoreDRARequests {
		controllers = append(controllers, deviceAllocationController)
	}

	if !options.FromContext(ctx).DisableClusterStateObservability {
		controllers = append(controllers,
			metricspod.NewController(s.Pods, s.Nodes),
			metricsnodepool.NewController(clock, s.NodePools, cloudProvider),
			metricsnode.NewController(s.NodeClaims, s.Nodes, s.Cluster),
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
	controllers = append(controllers, nodeclaimreboot.NewController(clock, kubeClient, cloudProvider, terminator.NewTerminator(clock, kubeClient, s.Pods, evictionQueue, recorder), recorder, s.Nodes, s.NodesByProviderID))
	// The repair disruption method is registered in the disruption controller. --legacy-node-repair instead runs the
	// legacy node.health controller.
	if len(cloudProvider.RepairPolicies()) != 0 && options.FromContext(ctx).FeatureGates.NodeRepair && options.FromContext(ctx).LegacyNodeRepair {
		controllers = append(controllers, legacyrepair.NewController(kubeClient, cloudProvider, s.Nodes, s.NodeClaims, s.NodeClaimsByProviderID, s.NodePools, s.Cluster, clock, recorder))
	}
	// Cluster state enforces each CapacityQuota it holds, which it follows only with the CapacityQuota feature gate; the
	// quota status controller reports whether each one's selector is valid.
	if options.FromContext(ctx).FeatureGates.CapacityQuota {
		controllers = append(controllers, capacityquota.NewController(clock, kubeClient, s.CapacityQuotas))
	}
	if options.FromContext(ctx).FeatureGates.StaticCapacity {
		controllers = append(controllers, staticprovisioning.NewController(cloudProvider, s.NodeClaims, s.NodePools, p))
		controllers = append(controllers, staticdeprovisioning.NewController(kubeClient, s.NodePools, s.NodeClaims, s.Pods, s.PodsByNode, cloudProvider, clock, recorder))
	}

	if options.FromContext(ctx).FeatureGates.NodeOverlay {
		controllers = append(controllers, clusternodeoverlay.NewController(s.NodeOverlays, s.NodePools, s.NodeClasses, s.InstanceTypes, s.Adjustments),
			nodeoverlay.NewController(clock, kubeClient, s.NodeOverlays))
	}

	if options.FromContext(ctx).FeatureGates.CapacityBuffer {
		controllers = append(controllers, capacitybuffer.NewController(kubeClient, p, virtualPodCache))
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

	if options.FromContext(ctx).FeatureGates.PodDeletionCostManagement {
		deletionCostQueue := deletioncost.NewQueue(kubeClient)
		controllers = append(controllers,
			deletionCostQueue,
			deletioncost.NewController(clock, kubeClient, cloudProvider, s.NodeClaims, s.PodsByNode, s.NodePools, s.InstanceTypes, deletionCostQueue),
		)
	}
	if o.enableVPAPrediction && options.FromContext(ctx).FeatureGates.PredictionEnabled {
		controllers = append(controllers, vpa.NewController(kubeClient, predictionStore, recorder))
	}

	return controllers
}
