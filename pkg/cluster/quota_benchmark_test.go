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

package cluster_test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// newQuotaFixture is newStoreFixture with the CapacityQuota feature gate.
func newQuotaFixture(numNodes, podsPerNode int) *storeFixture {
	opts := &options.Options{BatchMaxDuration: 10 * time.Second}
	opts.FeatureGates.CapacityQuota = true
	return newStoreFixtureWith(opts, numNodes, podsPerNode)
}

// quotaGenerations numbers the specs putQuota shows, as the API server's generations would.
var quotaGenerations atomic.Int64

// putQuota shows cluster state a CapacityQuota selecting by selector, at a new generation as the API server would give
// a spec change, which enforces it.
func (f *storeFixture) putQuota(name string, selector *metav1.LabelSelector) {
	q := &autoscalingv1beta1.CapacityQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("quota-" + name), Generation: quotaGenerations.Add(1)},
		Spec: autoscalingv1beta1.CapacityQuotaSpec{Selector: selector, Limits: autoscalingv1beta1.CapacityQuotaLimits{
			Resources: autoscalingv1beta1.ResourceList{autoscalingv1beta1.ResourceCPU: resource.MustParse("100000")},
		}},
	}
	f.version(q)
	f.srcs.Put(q)
}

func inPools(op metav1.LabelSelectorOperator, pools ...string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: v1.NodePoolLabelKey, Operator: op, Values: pools}}}
}

// BenchmarkClusterNodeClaimChurnQuotas is BenchmarkClusterNodeClaimChurn's drifted and podevent updates with 10
// CapacityQuotas, one per NodePool.
func BenchmarkClusterNodeClaimChurnQuotas(b *testing.B) {
	for _, update := range []struct {
		name string
		fn   func(*v1.NodeClaim, int) *v1.NodeClaim
	}{{"drifted", func(nc *v1.NodeClaim, i int) *v1.NodeClaim {
		nc = nc.DeepCopy()
		if i%2 == 0 {
			nc.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		} else {
			_ = nc.StatusConditions().Clear(v1.ConditionTypeDrifted)
		}
		return nc
	}}, {"podevent", func(nc *v1.NodeClaim, i int) *v1.NodeClaim {
		nc = nc.DeepCopy()
		nc.Status.LastPodEventTime = metav1.NewTime(time.Unix(int64(i), 0))
		return nc
	}}} {
		b.Run(update.name+"/quotas=10", func(b *testing.B) {
			f := newQuotaFixture(1000, 30)
			f.ingest()
			for p := range 10 {
				f.putQuota(fmt.Sprintf("q-%d", p), inPools(metav1.LabelSelectorOpIn, fmt.Sprintf("pool-%d", p)))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				n := i % len(f.nodeClaims)
				nc := update.fn(f.nodeClaims[n], i/len(f.nodeClaims))
				f.version(nc)
				f.srcs.Put(nc)
			}
		})
	}
}

// BenchmarkCapacityQuotaSelectorEdit edits one CapacityQuota's selector over 5000 NodeClaims, between two NodePools of
// the ten, so each edit moves 1000 NodeClaims out of the quota and 1000 in: by In, and by NotIn, which moves the same
// NodeClaims the other way.
func BenchmarkCapacityQuotaSelectorEdit(b *testing.B) {
	for _, op := range []metav1.LabelSelectorOperator{metav1.LabelSelectorOpIn, metav1.LabelSelectorOpNotIn} {
		b.Run(fmt.Sprintf("op=%s/nodeclaims=5000", op), func(b *testing.B) {
			f := newQuotaFixture(5000, 0)
			f.ingest()
			f.putQuota("q", inPools(op, "pool-0"))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				f.putQuota("q", inPools(op, fmt.Sprintf("pool-%d", (i+1)%2)))
			}
		})
	}
}
