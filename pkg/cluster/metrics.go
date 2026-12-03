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
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
)

// IntentConflictsTotal counts the conflicts an intent handle's Update returned: the entry's object, or the intent field
// the Update writes, changed between the read the write was computed from and the write. A conflict at a call site
// that retries is retried, which IntentRetriesTotal counts too, unless it's the last of an exhausted RetryOnConflict;
// one at a call site that requeues is returned to its controller.
var IntentConflictsTotal = opmetrics.NewPrometheusCounter(
	crmetrics.Registry,
	prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "cluster_state",
		Name:      "intent_conflicts_total",
		Help:      "Number of conflicts a conditional intent write returned because the entry's object or the intent field it writes changed since it was read. Labeled by store and field.",
	},
	[]opmetrics.Label{metrics.IntentStore, metrics.IntentField},
	opmetrics.Alpha,
)

// IntentRetriesTotal counts the conditional intent writes RetryOnConflict read and wrote again after a conflict.
var IntentRetriesTotal = opmetrics.NewPrometheusCounter(
	crmetrics.Registry,
	prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "cluster_state",
		Name:      "intent_retries_total",
		Help:      "Number of times a conditional intent write was read and written again after a conflict. Labeled by store and field.",
	},
	[]opmetrics.Label{metrics.IntentStore, metrics.IntentField},
	opmetrics.Alpha,
)

// ClaimsExpiredTotal counts claims that expired: the caller that reserved them never bound them to an object cluster
// state saw, or released them, such as after an ambiguous create failure. A steady rate means a caller drops
// reservations it should release.
var ClaimsExpiredTotal = opmetrics.NewPrometheusCounter(
	crmetrics.Registry,
	prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "cluster_state",
		Name:      "claims_expired_total",
		Help:      "Number of claims against limits that expired because the caller that reserved them never bound them to an object cluster state saw, or released them. Labeled by store.",
	},
	[]opmetrics.Label{metrics.ClaimStore},
	opmetrics.Alpha,
)

// countExpiry returns an OnExpire func that counts each expiry against store.
func countExpiry[K, H any](store opmetrics.Value) func(K, H) {
	return func(K, H) { ClaimsExpiredTotal.Inc(map[string]string{metrics.ClaimStoreLabel: store.Name}) }
}

var (
	PodSchedulingDecisionSeconds = opmetrics.NewPrometheusHistogram(
		crmetrics.Registry,
		prometheus.HistogramOpts{
			Namespace: metrics.Namespace,
			Subsystem: metrics.PodSubsystem,
			Name:      "scheduling_decision_duration_seconds",
			Help:      "The time it takes for Karpenter to first try to schedule a pod after it's been seen.",
			Buckets:   metrics.DurationBuckets(),
		},
		[]opmetrics.Label{},
		opmetrics.Alpha,
	)
)
