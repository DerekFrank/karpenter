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

// Package permits counts the permits against limits that expire, and checks and measures what permits count, for the
// pkg/cluster subpackages that issue them.
package permits

import (
	"time"

	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/awslabs/operatorpkg/state"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// PermitsExpiredTotal counts permits that expired: what they were issued for never counted itself in their place, nor
// did the caller surrender them, such as after an ambiguous write failure, or a NodeClaim that never counted a
// capacity. A steady rate means a caller drops permits it should surrender.
var PermitsExpiredTotal = opmetrics.NewPrometheusCounter(
	crmetrics.Registry,
	prometheus.CounterOpts{
		Namespace: metrics.Namespace,
		Subsystem: "cluster_state",
		Name:      "permits_expired_total",
		Help:      "Number of permits against limits that expired because what they were issued for never counted itself in their place, and the caller didn't surrender them. Labeled by store.",
	},
	[]opmetrics.Label{metrics.PermitStore},
	opmetrics.Alpha,
)

// CountExpiry returns a state.OnExpire func that counts each permit that expires against store.
func CountExpiry(store opmetrics.Value) func() {
	return func() { PermitsExpiredTotal.Inc(map[string]string{metrics.PermitStore.Name: store.Name}) }
}

// Beyond returns what a field counts with permits beyond what it counts without, dropping each resource it counts
// none of, or less of, where a permit is on another key than its source's own contribution.
func Beyond(with, without corev1.ResourceList) corev1.ResourceList {
	held := resources.Subtract(with, without)
	for name, q := range held {
		if q.Sign() <= 0 {
			delete(held, name)
		}
	}
	return held
}

// WithinLimits returns whether used, which counts the permits issued, is within every limit.
func WithinLimits(limits, used corev1.ResourceList) bool {
	for name, limit := range limits {
		if q := used[name]; q.Cmp(limit) > 0 {
			return false
		}
	}
	return true
}

// For returns the lifetime of a permit issued now for ttl, on clk: Until a ttl from now, or, for a ttl of 0, nothing,
// so that it holds until it's surrendered or its source's object goes.
func For(clk clock.Clock, ttl time.Duration) []state.JotOption {
	if ttl == 0 {
		return nil
	}
	return []state.JotOption{state.Until(clk.Now().Add(ttl))}
}
