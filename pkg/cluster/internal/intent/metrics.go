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

package intent

import (
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
)

// ConflictsTotal counts the conflicts an intent handle's Update returned: the entry's object, or the intent field
// the Update writes, changed between the read the write was computed from and the write. A conflict at a call site
// that retries is retried, which RetriesTotal counts too, unless it's the last of an exhausted RetryOnConflict;
// one at a call site that requeues is returned to its controller.
var ConflictsTotal = opmetrics.NewPrometheusCounter(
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

// RetriesTotal counts the conditional intent writes RetryOnConflict read and wrote again after a conflict.
var RetriesTotal = opmetrics.NewPrometheusCounter(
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

// ClaimsExpiredTotal counts holds that expired: what they were reserved for never counted itself in their place, nor
// did the caller release them, such as after an ambiguous write failure, or a NodeClaim that never counted a capacity.
// A steady rate means a caller drops holds it should release.
var ClaimsExpiredTotal = opmetrics.NewPrometheusCounter(
	crmetrics.Registry,
	prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "cluster_state",
		Name:      "claims_expired_total",
		Help:      "Number of holds against limits that expired because what they were reserved for never counted itself in their place, and the caller didn't release them. Labeled by store.",
	},
	[]opmetrics.Label{metrics.ClaimStore},
	opmetrics.Alpha,
)

// CountHoldExpiry returns a state.OnExpire func that counts each hold that expires against store.
func CountHoldExpiry(store opmetrics.Value) func() {
	return func() { ClaimsExpiredTotal.Inc(map[string]string{metrics.ClaimStoreLabel: store.Name}) }
}
