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

package metrics

import (
	"strconv"
	"strings"

	opmetrics "github.com/awslabs/operatorpkg/metrics"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

// BoolValues is the value set for a boolean dimension. The values are
// self-explanatory, so they carry no help text.
var BoolValues = []opmetrics.Value{{Name: strconv.FormatBool(true)}, {Name: strconv.FormatBool(false)}}

// reason dimension values, shared across the reason Labels below. A value that
// applies to more than one reason Label is declared once here and referenced by
// each Label that emits it.
var (
	reasonProvisioned          = opmetrics.Value{Name: ProvisionedReason, Help: "Capacity was provisioned for pending pods."}
	reasonExpired              = opmetrics.Value{Name: ExpiredReason, Help: "The Node exceeded its expiration."}
	reasonUnhealthy            = opmetrics.Value{Name: UnhealthyReason, Help: "The node failed a node-repair health check."}
	reasonGarbageCollected     = opmetrics.Value{Name: GarbageCollectedReason, Help: "The NodeClaim's backing instance was gone and it was garbage collected."}
	reasonInsufficientCapacity = opmetrics.Value{Name: InsufficientCapacityReason, Help: "The cloud provider had insufficient capacity to launch the NodeClaim."}
	reasonNodeClassNotReady    = opmetrics.Value{Name: NodeClassNotReadyReason, Help: "The NodeClaim's NodeClass was not ready."}
	reasonRegistrationTimeout  = opmetrics.Value{Name: RegistrationTimeoutReason, Help: "The NodeClaim's node did not register within the liveness timeout."}
	reasonLaunchTimeout        = opmetrics.Value{Name: LaunchTimeoutReason, Help: "The NodeClaim's backing instance did not launch within the liveness timeout."}
	reasonUnderutilized        = opmetrics.Value{Name: strings.ToLower(string(v1.DisruptionReasonUnderutilized)), Help: "The node was underutilized."}
	reasonEmpty                = opmetrics.Value{Name: strings.ToLower(string(v1.DisruptionReasonEmpty)), Help: "The node had no workload pods."}
	reasonDrifted              = opmetrics.Value{Name: strings.ToLower(string(v1.DisruptionReasonDrifted)), Help: "The node drifted from its desired specification."}
)

// disruptionReasonValues are the voluntary-disruption reasons, shared by the
// disruption metrics and the NodeClaim/Pod disruption counters.
var disruptionReasonValues = []opmetrics.Value{reasonUnderutilized, reasonEmpty, reasonDrifted, reasonUnhealthy}

// nodeClaimDisruptedReasonValues is the union of every reason a NodeClaim is
// disrupted: the voluntary-disruption reasons plus the involuntary paths.
var nodeClaimDisruptedReasonValues = []opmetrics.Value{
	reasonUnhealthy,
	reasonExpired,
	reasonGarbageCollected,
	reasonInsufficientCapacity,
	reasonNodeClassNotReady,
	reasonRegistrationTimeout,
	reasonLaunchTimeout,
	reasonUnderutilized,
	reasonEmpty,
	reasonDrifted,
}

// Metric dimensions and their values are described with opmetrics.Label /
// opmetrics.Value (from operatorpkg, so Karpenter and operatorpkg share one type).
// See AGENTS.md for the conventions.

// Label-name constants, referenced by metric declarations.
const (
	NodePoolLabel            = "nodepool"
	ReasonLabel              = "reason"
	ResourceTypeLabel        = "resource_type"
	CapacityTypeLabel        = "capacity_type"
	ZoneLabel                = "zone"
	MinValuesRelaxedLabel    = "min_values_relaxed"
	ConsolidationPolicyLabel = "consolidation_policy"
	TerminationModeLabel     = "termination_mode"
	ControllerLabel          = "controller"
	// StoreLabel is the dimension of the cluster state store a metric is about.
	StoreLabel       = "store"
	ClaimStoreLabel  = StoreLabel
	IntentFieldLabel = "field"
)

// Names of the intent store dimension's values: the cluster state stores whose entries hold intent written with Update.
const (
	nodeClaimIntentStore     = "nodeclaim"
	nodePoolIntentStore      = "nodepool"
	podIntentStore           = "pod"
	capacityQuotaIntentStore = "capacityquota"
	nodeClassIntentStore     = "nodeclass"
)

// Names of the intent field dimension's values: the intent fields written with Update.
const (
	deletionIntentField          = "deletion"
	nominationIntentField        = "nomination"
	bufferPodsIntentField        = "buffer_pods"
	registrationIntentField      = "registration"
	driftBackoffIntentField      = "drift_backoff"
	driftWindowIntentField       = "drift_window"
	schedulingIntentField        = "scheduling"
	enforcedIntentField          = "enforced"
	publishedIntentField         = "published"
	attemptedIntentField         = "attempted"
	overlaysEvaluatedIntentField = "overlays_evaluated"
)

// Names of the claim store dimension's values: the cluster state stores that hold claims.
const (
	nodePoolClaimStore      = "nodepool"
	capacityQuotaClaimStore = "capacityquota"
)

// Shared core metric dimensions. Provider packages and core controllers should
// reference these rather than redeclaring the same dimension.
var (
	// NodePoolClaimStore and CapacityQuotaClaimStore are the values of the ClaimStore dimension.
	NodePoolClaimStore      = opmetrics.Value{Name: nodePoolClaimStore, Help: "NodePool limits: static node counts and resource limits."}
	CapacityQuotaClaimStore = opmetrics.Value{Name: capacityQuotaClaimStore, Help: "CapacityQuota limits."}
	// ClaimStore is the cluster state store a claim was held in.
	ClaimStore = opmetrics.Label{
		Name:   ClaimStoreLabel,
		Help:   "The cluster state store the claim was held in.",
		Values: []opmetrics.Value{NodePoolClaimStore, CapacityQuotaClaimStore},
	}
	// NodeClaimIntentStore, NodePoolIntentStore, PodIntentStore, CapacityQuotaIntentStore and NodeClassIntentStore are
	// the values of the IntentStore dimension.
	NodeClaimIntentStore     = opmetrics.Value{Name: nodeClaimIntentStore, Help: "The NodeClaims: their nodes' deletion marks and buffer pod counts."}
	NodePoolIntentStore      = opmetrics.Value{Name: nodePoolIntentStore, Help: "The NodePools: their recorded launch outcomes and drift back-off."}
	PodIntentStore           = opmetrics.Value{Name: podIntentStore, Help: "The pods: what the provisioner decided as it scheduled each."}
	CapacityQuotaIntentStore = opmetrics.Value{Name: capacityQuotaIntentStore, Help: "The CapacityQuotas: the quota enforced from each."}
	NodeClassIntentStore     = opmetrics.Value{Name: nodeClassIntentStore, Help: "The NodeClasses: the generations whose instance types the feed last attempted and published, and the published generation the NodeOverlays were matched against."}
	// IntentStore is the cluster state store whose entry an intent field is on.
	IntentStore = opmetrics.Label{
		Name:   StoreLabel,
		Help:   "The cluster state store whose entry the intent field is on.",
		Values: []opmetrics.Value{NodeClaimIntentStore, NodePoolIntentStore, PodIntentStore, CapacityQuotaIntentStore, NodeClassIntentStore},
	}
	// DeletionIntentField, NominationIntentField, BufferPodsIntentField, RegistrationIntentField,
	// DriftBackoffIntentField, DriftWindowIntentField, SchedulingIntentField, EnforcedIntentField, PublishedIntentField,
	// AttemptedIntentField and OverlaysEvaluatedIntentField are the values of the IntentField dimension.
	DeletionIntentField          = opmetrics.Value{Name: deletionIntentField, Help: "A NodeClaim's deletion mark, which the disruption queue holds while a command disrupts its node."}
	NominationIntentField        = opmetrics.Value{Name: nominationIntentField, Help: "A NodeClaim's nomination for a pending pod in a recent scheduling pass, until it lapses."}
	BufferPodsIntentField        = opmetrics.Value{Name: bufferPodsIntentField, Help: "The CapacityBuffer pods the provisioner's last scheduling pass placed on a NodeClaim's node."}
	RegistrationIntentField      = opmetrics.Value{Name: registrationIntentField, Help: "A NodePool's recent launch outcomes, which the NodeClaim lifecycle controller records."}
	DriftBackoffIntentField      = opmetrics.Value{Name: driftBackoffIntentField, Help: "A NodePool's drift replacement back-off level, which disruption escalates and resets."}
	DriftWindowIntentField       = opmetrics.Value{Name: driftWindowIntentField, Help: "A NodePool's drift back-off window, which disruption arms and which lapses at its end."}
	SchedulingIntentField        = opmetrics.Value{Name: schedulingIntentField, Help: "What the provisioner decided about a pod as it scheduled it: when it acked and decided on it, and the NodeClaim it simulated it on."}
	EnforcedIntentField          = opmetrics.Value{Name: enforcedIntentField, Help: "The quota enforced from a CapacityQuota, and the version of it the quota is built from."}
	PublishedIntentField         = opmetrics.Value{Name: publishedIntentField, Help: "The NodeClass generation whose instance types the instance type feed last published."}
	AttemptedIntentField         = opmetrics.Value{Name: attemptedIntentField, Help: "The NodeClass generation the instance type feed last asked the provider for instance types of, whatever the outcome."}
	OverlaysEvaluatedIntentField = opmetrics.Value{Name: overlaysEvaluatedIntentField, Help: "The published NodeClass generation whose instance types the nodeoverlay controller last matched the NodeOverlays against."}
	// IntentField is the intent field an intent write wrote.
	IntentField = opmetrics.Label{
		Name: IntentFieldLabel,
		Help: "The intent field the write wrote.",
		Values: []opmetrics.Value{DeletionIntentField, NominationIntentField, BufferPodsIntentField, RegistrationIntentField, DriftBackoffIntentField,
			DriftWindowIntentField, SchedulingIntentField, EnforcedIntentField, PublishedIntentField, AttemptedIntentField, OverlaysEvaluatedIntentField},
	}
	NodePool = opmetrics.Label{
		Name: NodePoolLabel,
		Help: "The name of the NodePool that owns the resource.",
	}
	// DisruptionReason is the `reason` dimension for voluntary-disruption metrics.
	DisruptionReason = opmetrics.Label{
		Name:   ReasonLabel,
		Help:   "The voluntary-disruption reason.",
		Values: disruptionReasonValues,
	}
	// NodeClaimCreatedReason is the `reason` dimension for the NodeClaim create
	// counter: provisioning, plus the disruption reasons (disruption creates
	// replacement NodeClaims).
	NodeClaimCreatedReason = opmetrics.Label{
		Name:   ReasonLabel,
		Help:   "Why the NodeClaim was created.",
		Values: append([]opmetrics.Value{reasonProvisioned}, disruptionReasonValues...),
	}
	// NodeClaimDisruptedReason is the `reason` dimension for the NodeClaim/Pod
	// disruption counters: the union of every path that disrupts a NodeClaim.
	NodeClaimDisruptedReason = opmetrics.Label{
		Name:   ReasonLabel,
		Help:   "Why the NodeClaim was disrupted.",
		Values: nodeClaimDisruptedReasonValues,
	}
	ResourceType = opmetrics.Label{
		Name: ResourceTypeLabel,
		Help: "The Kubernetes resource type, e.g. `cpu`, `memory`, `pods`.",
	}
	CapacityType = opmetrics.Label{
		Name: CapacityTypeLabel,
		Help: "The capacity type of the instance.",
		Values: []opmetrics.Value{
			{
				Name: v1.CapacityTypeOnDemand,
				Help: "On-demand capacity.",
			},
			{
				Name: v1.CapacityTypeSpot,
				Help: "Spot capacity, which can be reclaimed by the cloud provider.",
			},
			{
				Name: v1.CapacityTypeReserved,
				Help: "Reserved capacity, backed by a capacity reservation.",
			},
		},
	}
	Zone = opmetrics.Label{
		Name: ZoneLabel,
		Help: "The availability zone of the instance.",
	}
	MinValuesRelaxed = opmetrics.Label{
		Name:   MinValuesRelaxedLabel,
		Help:   "Whether minValues requirements were relaxed to satisfy scheduling.",
		Values: BoolValues,
	}
	ConsolidationPolicy = opmetrics.Label{
		Name: ConsolidationPolicyLabel,
		Help: "The NodePool consolidation policy in effect.",
		Values: []opmetrics.Value{
			// Emitted snake-cased: queue.go applies pretty.ToSnakeCase to the policy.
			{
				Name: pretty.ToSnakeCase(string(v1.ConsolidationPolicyWhenEmpty)),
				Help: "Consolidate only empty nodes (nodes running only pods with no disruption cost, e.g. DaemonSets).",
			},
			{
				Name: pretty.ToSnakeCase(string(v1.ConsolidationPolicyBalanced)),
				Help: "Consolidate nodes where the cost savings outweigh the disruption to running pods.",
			},
			{
				Name: pretty.ToSnakeCase(string(v1.ConsolidationPolicyWhenEmptyOrUnderutilized)),
				Help: "Consolidate any node that can be removed or replaced to reduce cost.",
			},
		},
	}
	TerminationMode = opmetrics.Label{
		Name: TerminationModeLabel,
		Help: "The termination mode used to disrupt the node.",
		Values: []opmetrics.Value{
			{
				Name: TerminationModeGraceful,
				Help: "The NodeClaim has no terminationGracePeriod, so termination respects blocking pod PDBs and the do-not-disrupt annotation.",
			},
			{
				Name: TerminationModeEventual,
				Help: "The NodeClaim has a positive terminationGracePeriod, so termination is bounded by it and overrides blocking pod PDBs and the do-not-disrupt annotation.",
			},
			{
				Name: TerminationModeForceful,
				Help: "The NodeClaim has a zero (non-positive) terminationGracePeriod, so it is terminated immediately.",
			},
		},
	}
	Controller = opmetrics.Label{
		Name: ControllerLabel,
		Help: "The name of the controller that emitted the metric.",
	}
)
