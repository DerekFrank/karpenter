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

// Package holds counts the holds against limits that expire, for the pkg/cluster subpackages that hold them.
package holds

import (
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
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

// CountExpiry returns a state.OnExpire func that counts each hold that expires against store.
func CountExpiry(store opmetrics.Value) func() {
	return func() { ClaimsExpiredTotal.Inc(map[string]string{metrics.ClaimStoreLabel: store.Name}) }
}
