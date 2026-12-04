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

package nodepool_test

import (
	"context"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/metrics/nodepool"
	"sigs.k8s.io/karpenter/pkg/metrics"
	coreoptions "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var nodePoolController *nodepool.Controller
var ctx context.Context
var env *test.Environment
var cp *fake.CloudProvider
var cs karpentercluster.State

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "NodePoolMetrics")
}

var _ = BeforeSuite(func() {
	ctx = coreoptions.ToContext(ctx, test.Options())
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	cp = fake.NewCloudProvider()
})

var _ = BeforeEach(func() {
	cs = karpentercluster.New(ctx, env.Clock, env.Overlay, cp, karpentercluster.WithSources(env.Sources))
	DeferCleanup(cs.Close)
	UseInstanceTypeFeed(cs, cp)
	nodePoolController = nodepool.NewController(env.Clock, cs.NodePoolState, cp, cs.Cost)
	Expect(nodePoolController.Register(ctx, nil)).To(Succeed())
	DeferCleanup(func() { crmetrics.Registry.Unregister(nodePoolController.Collector()) })
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("Metrics", func() {
	var nodePool *v1.NodePool
	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Template: v1.NodeClaimTemplate{
					Spec: v1.NodeClaimTemplateSpec{
						NodeClassRef: &v1.NodeClassReference{
							Group: "karpenter.test.sh",
							Kind:  "TestNodeClass",
							Name:  "default",
						},
					},
				},
			},
		})
	})
	DescribeTable(
		"should update the nodepool limit metrics",
		func(isNodePoolManaged bool) {
			limits := v1.Limits{
				corev1.ResourceCPU:              resource.MustParse("10"),
				corev1.ResourceMemory:           resource.MustParse("10Mi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("100Gi"),
			}
			nodePool.Spec.Limits = limits
			if !isNodePoolManaged {
				nodePool.Spec.Template.Spec.NodeClassRef = &v1.NodeClassReference{
					Group: "karpenter.test.sh",
					Kind:  "UnmanagedNodeClass",
					Name:  "default",
				}
			}
			ExpectApplied(ctx, env.Client, nodePool)

			for k, v := range limits {
				m, found := FindMetricWithLabelValues("karpenter_nodepools_limit", map[string]string{
					metrics.NodePoolLabel:     nodePool.GetName(),
					metrics.ResourceTypeLabel: strings.ReplaceAll(k.String(), "-", "_"),
				})
				Expect(found).To(Equal(isNodePoolManaged))
				if isNodePoolManaged {
					Expect(m.GetGauge().GetValue()).To(BeNumerically("~", v.AsApproximateFloat64()))
				}
			}
		},
		Entry("should update the nodepool limit metrics", true),
		Entry("should ignore nodepools not managed by this instance of Karpenter", false),
	)
	It("should update the nodepool usage metrics", func() {
		resources := corev1.ResourceList{
			corev1.ResourceCPU:              resource.MustParse("10"),
			corev1.ResourceMemory:           resource.MustParse("10Mi"),
			corev1.ResourceEphemeralStorage: resource.MustParse("100Gi"),
		}
		nodePool.Status.Resources = resources

		ExpectApplied(ctx, env.Client, nodePool)

		for k, v := range resources {
			m, found := FindMetricWithLabelValues("karpenter_nodepools_usage", map[string]string{
				metrics.NodePoolLabel:     nodePool.GetName(),
				metrics.ResourceTypeLabel: strings.ReplaceAll(k.String(), "-", "_"),
			})
			Expect(found).To(BeTrue())
			Expect(m.GetGauge().GetValue()).To(BeNumerically("~", v.AsApproximateFloat64()))
		}
	})
	It("should delete the nodepool state metrics on nodepool delete", func() {
		expectedMetrics := []string{"karpenter_nodepools_limit", "karpenter_nodepools_usage"}
		nodePool.Spec.Limits = v1.Limits{
			corev1.ResourceCPU:              resource.MustParse("100"),
			corev1.ResourceMemory:           resource.MustParse("100Mi"),
			corev1.ResourceEphemeralStorage: resource.MustParse("1000Gi"),
		}
		nodePool.Status.Resources = corev1.ResourceList{
			corev1.ResourceCPU:              resource.MustParse("10"),
			corev1.ResourceMemory:           resource.MustParse("10Mi"),
			corev1.ResourceEphemeralStorage: resource.MustParse("100Gi"),
		}
		ExpectApplied(ctx, env.Client, nodePool)

		for _, name := range expectedMetrics {
			_, found := FindMetricWithLabelValues(name, map[string]string{
				metrics.NodePoolLabel: nodePool.GetName(),
			})
			Expect(found).To(BeTrue())
		}

		ExpectDeleted(ctx, env.Client, nodePool)

		for _, name := range expectedMetrics {
			_, found := FindMetricWithLabelValues(name, map[string]string{
				metrics.NodePoolLabel: nodePool.GetName(),
			})
			Expect(found).To(BeFalse())
		}
	})
	Context("drift backoff metric", func() {
		const metricName = "karpenter_nodepools_drift_backoff_seconds"
		// backOff arms the NodePool's drift back-off window for a minute, as disruption does after a failed drift.
		backOff := func() {
			GinkgoHelper()
			now := env.Clock.Now()
			e, _ := cs.NodePoolState.Get(nodePool.Name)
			e.Intent.DriftBackoff.Value = karpentercluster.DriftBackoff{Level: 1, LastFailure: now}
			Expect(cs.DriftBackoffs.Update(nodePool.Name, &e)).To(Succeed())
			e.Intent.DriftWindow = state.Intended[int]{Value: 1, Until: now.Add(time.Minute)}
			Expect(cs.DriftBackoffs.UpdateWindow(nodePool.Name, &e)).To(Succeed())
		}
		expectRemaining := func(seconds float64) {
			GinkgoHelper()
			m, found := FindMetricWithLabelValues(metricName, map[string]string{metrics.NodePoolLabel: nodePool.Name})
			Expect(found).To(BeTrue())
			Expect(m.GetGauge().GetValue()).To(BeNumerically("~", seconds))
		}
		expectAbsent := func() {
			GinkgoHelper()
			_, found := FindMetricWithLabelValues(metricName, map[string]string{metrics.NodePoolLabel: nodePool.Name})
			Expect(found).To(BeFalse())
		}

		It("should publish the remaining backoff and update it over time", func() {
			ExpectApplied(ctx, env.Client, nodePool)
			backOff()
			expectRemaining(60)

			env.Clock.Step(15 * time.Second)
			expectRemaining(45)
		})
		It("should delete the metric when backoff is reset", func() {
			ExpectApplied(ctx, env.Client, nodePool)
			backOff()
			expectRemaining(60)

			Expect(cs.DriftBackoffs.Reset(nodePool.Name)).To(Succeed())
			expectAbsent()
		})
		It("should delete the metric when the backoff window expires", func() {
			ExpectApplied(ctx, env.Client, nodePool)
			backOff()
			expectRemaining(60)

			env.Clock.Step(time.Minute + time.Second)
			expectAbsent()
		})
		It("should delete the metric when the NodePool is deleted", func() {
			ExpectApplied(ctx, env.Client, nodePool)
			backOff()
			expectRemaining(60)

			ExpectDeleted(ctx, env.Client, nodePool)
			expectAbsent()
		})
	})
})
