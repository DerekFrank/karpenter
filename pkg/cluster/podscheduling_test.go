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
	"sync"
	"time"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Pod Ack", func() {
	It("should only mark pods as schedulable once", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		nn := client.ObjectKeyFromObject(pod)

		setTime := PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(setTime.IsZero()).To(BeTrue())

		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"n1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
		setTime = PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(setTime.IsZero()).To(BeFalse())

		newTime := PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(newTime.Compare(setTime)).To(Equal(0))
		Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(BeEquivalentTo("nc1"))
	})
	It("should delete pod schedulable time and pod to nodeClaim mapping if we get error for the pod", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		nn := client.ObjectKeyFromObject(pod)

		setTime := PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(setTime.IsZero()).To(BeTrue())
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"n1": {pod}}, nil)
		setTime = PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(setTime.IsZero()).To(BeFalse())

		karpentercluster.PodScheduling(cs).MarkDecisions(map[*corev1.Pod]error{
			pod: fmt.Errorf("ignoring pod"),
		}, nil, nil)
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
		Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(BeEquivalentTo(""))
	})
	It("should drop the pod's scheduling fields with the pod", func() {
		pod := test.Pod()
		nodePool.StatusConditions().SetTrue(v1.ConditionTypeNodeRegistrationHealthy)
		ExpectApplied(ctx, env.Client, pod, nodePool)

		nn := client.ObjectKeyFromObject(pod)
		// This will store the pod mappings
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeFalse())
		Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt.IsZero()).To(BeFalse())
		Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(BeEquivalentTo("nc1"))

		// The fields are kept per pod, so they drop with it.
		ExpectDeleted(ctx, env.Client, pod)
		Eventually(func(g Gomega) {
			g.Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
			g.Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt.IsZero()).To(BeTrue())
			g.Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(BeEquivalentTo(""))
			g.Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(BeEmpty())
		}).Should(Succeed())
	})
	It("should notify the pod's record of each write", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		nn := client.ObjectKeyFromObject(pod)
		var mu sync.Mutex
		var seen []clusterpod.SchedulingFields
		DeferCleanup(statetest.Notified(cs.Pods.Source(nil), func(r reconcile.Request) {
			if r.NamespacedName == nn {
				mu.Lock()
				defer mu.Unlock()
				seen = append(seen, PodSchedulingOf(cs.Pods, nn))
			}
		}))

		karpentercluster.PodScheduling(cs).Ack(pod)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
		mu.Lock()
		defer mu.Unlock()
		Expect(seen).ToNot(BeEmpty())
		Expect(seen[0].AckedAt.IsZero()).To(BeFalse(), "want the ack notified")
		Expect(seen[len(seen)-1]).To(Equal(PodSchedulingOf(cs.Pods, nn)), "want the last write notified")
		Expect(seen[len(seen)-1].NodeClaim).To(Equal("nc1"))
	})
	It("should set each time once when Ack and MarkDecisions race", func() {
		pods := make([]*corev1.Pod, 200)
		for i := range pods {
			pods[i] = test.Pod()
		}
		ExpectApplied(ctx, env.Client, lo.Map(pods, func(p *corev1.Pod, _ int) client.Object { return p })...)
		Eventually(func() bool {
			return lo.EveryBy(pods, func(p *corev1.Pod) bool { _, ok := cs.Pods.Get(client.ObjectKeyFromObject(p)); return ok })
		}).Should(BeTrue())
		start := env.Clock.Now()
		for _, pod := range pods {
			var wg sync.WaitGroup
			wg.Go(func() { karpentercluster.PodScheduling(cs).Ack(pod) })
			wg.Go(func() {
				karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
			})
			wg.Wait()
		}
		for _, pod := range pods {
			got := PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(pod))
			Expect(got.AckedAt).To(Equal(start), "pod %s lost its ack: %+v", pod.Name, got)
			Expect(got.DecidedAt).To(Equal(start), "pod %s lost its decision: %+v", pod.Name, got)
			Expect(got.SchedulableAt).To(Equal(start), "pod %s lost its schedulable time: %+v", pod.Name, got)
			Expect(got.NodeClaim).To(Equal("nc1"))
		}
		// Later writes set none of the times again.
		env.Clock.Step(time.Minute)
		for _, pod := range pods {
			var wg sync.WaitGroup
			wg.Go(func() { karpentercluster.PodScheduling(cs).Ack(pod) })
			wg.Go(func() {
				karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, nil)
			})
			wg.Wait()
			got := PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(pod))
			Expect(got.AckedAt).To(Equal(start))
			Expect(got.DecidedAt).To(Equal(start))
			Expect(got.SchedulableAt).To(Equal(start))
		}
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(HaveLen(len(pods)))
	})
	It("should observe a pod's decision latency once when two decisions race", func() {
		clusterpod.SchedulingDecisionSeconds.Reset()
		pods := make([]*corev1.Pod, 200)
		for i := range pods {
			pods[i] = test.Pod()
		}
		ExpectApplied(ctx, env.Client, lo.Map(pods, func(p *corev1.Pod, _ int) client.Object { return p })...)
		Eventually(func() bool {
			return lo.EveryBy(pods, func(p *corev1.Pod) bool { _, ok := cs.Pods.Get(client.ObjectKeyFromObject(p)); return ok })
		}).Should(BeTrue())
		karpentercluster.PodScheduling(cs).Ack(pods...)
		for _, pod := range pods {
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, nil)
				})
			}
			wg.Wait()
			Expect(PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(pod)).DecidedAt.IsZero()).To(BeFalse())
		}
		ExpectMetricHistogramSampleCountValue("karpenter_pods_scheduling_decision_duration_seconds", uint64(len(pods)), nil)
	})
	It("should start a pod recreated under a name with no scheduling fields, and no NodeClaim mapping", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		nn := client.ObjectKeyFromObject(pod)
		karpentercluster.PodScheduling(cs).Ack(pod)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(ConsistOf(nn))
		uid := ExpectExists(ctx, env.Client, pod).UID

		ExpectDeleted(ctx, env.Client, pod)
		recreated := test.Pod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}})
		ExpectApplied(ctx, env.Client, recreated)
		Eventually(func() types.UID {
			e, ok := cs.Pods.Get(nn)
			if !ok {
				return ""
			}
			return e.Object.UID
		}).ShouldNot(Or(BeEmpty(), Equal(uid)))
		Expect(PodSchedulingOf(cs.Pods, nn)).To(BeZero())
		Eventually(func() []types.NamespacedName {
			return state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))
		}).Should(BeEmpty())

		// Its own writes count from none.
		karpentercluster.PodScheduling(cs).MapToNodeClaims(map[string][]*corev1.Pod{"nc2": {recreated}})
		Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(Equal("nc2"))
		Expect(PodSchedulingOf(cs.Pods, nn).AckedAt.IsZero()).To(BeTrue())
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc2", client.UnsafeDisableDeepCopy))).To(ConsistOf(nn))
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(BeEmpty())
	})
	It("should keep nothing for a pod the pod store doesn't hold", func() {
		pod := test.Pod()
		nn := client.ObjectKeyFromObject(pod)
		karpentercluster.PodScheduling(cs).Ack(pod)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, map[string][]*corev1.Pod{"nc1": {pod}})
		Expect(PodSchedulingOf(cs.Pods, nn)).To(BeZero())
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(BeEmpty())

		// A pod created afterwards starts with no scheduling fields.
		ExpectApplied(ctx, env.Client, pod)
		Expect(PodSchedulingOf(cs.Pods, nn)).To(BeZero())
	})
	It("should not store scheduling times for pods that are already bound to a node", func() {
		pod := test.Pod(test.PodOptions{NodeName: "test-node"})
		ExpectApplied(ctx, env.Client, pod)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{nodePool.Name: {pod}}, nil)
		nn := client.ObjectKeyFromObject(pod)
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
		Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt.IsZero()).To(BeTrue())
	})
	It("should keep each scheduling time from the first time it is set", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		nn := client.ObjectKeyFromObject(pod)
		karpentercluster.PodScheduling(cs).Ack(pod)
		ackedAt := PodSchedulingOf(cs.Pods, nn).AckedAt
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, nil)
		decidedAt, schedulableAt := PodSchedulingOf(cs.Pods, nn).DecidedAt, PodSchedulingOf(cs.Pods, nn).SchedulableAt
		Expect(ackedAt.IsZero()).To(BeFalse())
		Expect(decidedAt.IsZero()).To(BeFalse())
		Expect(schedulableAt.IsZero()).To(BeFalse())

		env.Clock.Step(time.Minute)
		karpentercluster.PodScheduling(cs).Ack(pod)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, nil)
		Expect(PodSchedulingOf(cs.Pods, nn).AckedAt).To(Equal(ackedAt))
		Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt).To(Equal(decidedAt))
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt).To(Equal(schedulableAt))

		// A failed decision clears the schedulable time, and the next success sets it anew; the decision time stays.
		karpentercluster.PodScheduling(cs).MarkDecisions(map[*corev1.Pod]error{pod: fmt.Errorf("ignoring pod")}, nil, nil)
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
		env.Clock.Step(time.Minute)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod}}, nil)
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt).To(Equal(env.Clock.Now()))
		Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt).To(Equal(decidedAt))
	})
})

var _ = Describe("Pods Mapped To NodeClaim", func() {
	It("should look up the pods mapped to each NodeClaim, following a pod that moves", func() {
		a, b, c := test.Pod(), test.Pod(), test.Pod()
		ExpectApplied(ctx, env.Client, a, b, c)
		karpentercluster.PodScheduling(cs).MapToNodeClaims(map[string][]*corev1.Pod{"nc1": {a, b}, "nc2": {c}})
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(ConsistOf(client.ObjectKeyFromObject(a), client.ObjectKeyFromObject(b)))
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc2", client.UnsafeDisableDeepCopy))).To(ConsistOf(client.ObjectKeyFromObject(c)))
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc3", client.UnsafeDisableDeepCopy))).To(BeEmpty())

		// The most recent scheduling decision for a pod moves it to its new NodeClaim.
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {b}}, map[string][]*corev1.Pod{"nc2": {b}})
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(ConsistOf(client.ObjectKeyFromObject(a)))
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc2", client.UnsafeDisableDeepCopy))).To(ConsistOf(client.ObjectKeyFromObject(b), client.ObjectKeyFromObject(c)))

		// A pod that fails to schedule maps to no NodeClaim.
		karpentercluster.PodScheduling(cs).MarkDecisions(map[*corev1.Pod]error{a: fmt.Errorf("ignoring pod")}, nil, nil)
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(BeEmpty())
		Expect(PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(a)).NodeClaim).To(BeEmpty())
	})
	It("should drop every scheduling field of a deleted pod, and its NodeClaim mapping", func() {
		pod, other := test.Pod(), test.Pod()
		ExpectApplied(ctx, env.Client, pod, other)
		nn := client.ObjectKeyFromObject(pod)
		karpentercluster.PodScheduling(cs).Ack(pod, other)
		karpentercluster.PodScheduling(cs).MarkDecisions(nil, map[string][]*corev1.Pod{"np1": {pod, other}}, map[string][]*corev1.Pod{"nc1": {pod, other}})
		Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(HaveLen(2))

		ExpectDeleted(ctx, env.Client, pod)
		Eventually(func(g Gomega) {
			g.Expect(PodSchedulingOf(cs.Pods, nn).AckedAt.IsZero()).To(BeTrue())
			g.Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt.IsZero()).To(BeTrue())
			g.Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
			g.Expect(PodSchedulingOf(cs.Pods, nn).NodeClaim).To(BeEmpty())
			g.Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(ConsistOf(client.ObjectKeyFromObject(other)))
		}).Should(Succeed())
		Expect(PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(other)).AckedAt.IsZero()).To(BeFalse())

		ExpectDeleted(ctx, env.Client, other)
		Eventually(func(g Gomega) {
			g.Expect(state.Keys(clusterpod.BySimulatedNodeClaim.List(cs.Pods.Reader, "nc1", client.UnsafeDisableDeepCopy))).To(BeEmpty())
			g.Expect(PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(other)).AckedAt.IsZero()).To(BeTrue())
		}).Should(Succeed())
	})
})

var _ = Describe("Buffer Pod Counts", func() {
	BeforeEach(func() {
		// Buffer pod counts are kept with each NodeClaim, by name.
		for _, name := range []string{"provider-a", "provider-b", "provider-c"} {
			nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}})
			ExpectApplied(ctx, env.Client, nodeClaim)
		}
	})
	It("should return false for unknown NodeClaims", func() {
		Expect(hasBufferPods("unknown-nodeclaim")).To(BeFalse())
		Expect(bufferPodCount("unknown-nodeclaim")).To(Equal(0))
	})
	It("should not keep counts for a NodeClaim cluster state doesn't hold", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{"unknown-nodeclaim": 2})
		Expect(bufferPodCount("unknown-nodeclaim")).To(Equal(0))
	})
	It("should drop a NodeClaim's counts once the NodeClaim is gone", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{"provider-a": 2})
		nodeClaim := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "provider-a"}}
		ExpectFinalizersRemoved(ctx, env.Client, nodeClaim)
		ExpectDeleted(ctx, env.Client, nodeClaim)
		Eventually(func() int { return bufferPodCount("provider-a") }).Should(Equal(0))
	})
	It("should not count a NodeClaim's counts for another NodeClaim recreated under its name", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{"provider-a": 2})
		Expect(bufferPodCount("provider-a")).To(Equal(2))
		nodeClaim := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "provider-a"}}
		ExpectFinalizersRemoved(ctx, env.Client, nodeClaim)
		ExpectDeleted(ctx, env.Client, nodeClaim)
		ExpectApplied(ctx, env.Client, test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "provider-a"}}))
		Eventually(func() bool { _, ok := cs.NodeClaims.Get("provider-a"); return ok }).Should(BeTrue())
		Expect(bufferPodCount("provider-a")).To(Equal(0))
		Expect(hasBufferPods("provider-a")).To(BeFalse())
	})

	It("should track buffer pods after UpdateBufferPodCounts", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{
			"provider-a": 3,
			"provider-b": 1,
		})
		Expect(hasBufferPods("provider-a")).To(BeTrue())
		Expect(bufferPodCount("provider-a")).To(Equal(3))
		Expect(hasBufferPods("provider-b")).To(BeTrue())
		Expect(bufferPodCount("provider-b")).To(Equal(1))
		Expect(hasBufferPods("provider-c")).To(BeFalse())
	})

	It("should clear old entries when UpdateBufferPodCounts is called with new map", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{
			"provider-a": 5,
		})
		Expect(hasBufferPods("provider-a")).To(BeTrue())

		// Update with a map that doesn't contain provider-a
		karpentercluster.BufferPods(cs).Replace(map[string]int{
			"provider-b": 2,
		})
		Expect(hasBufferPods("provider-a")).To(BeFalse())
		Expect(bufferPodCount("provider-a")).To(Equal(0))
		Expect(hasBufferPods("provider-b")).To(BeTrue())
		Expect(bufferPodCount("provider-b")).To(Equal(2))
	})

	It("should clear all entries when called with empty map", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{
			"provider-a": 3,
			"provider-b": 1,
		})
		karpentercluster.BufferPods(cs).Replace(map[string]int{})
		Expect(hasBufferPods("provider-a")).To(BeFalse())
		Expect(hasBufferPods("provider-b")).To(BeFalse())
	})

	It("should not store entries with count zero", func() {
		karpentercluster.BufferPods(cs).Replace(map[string]int{
			"provider-a": 0,
			"provider-b": 3,
		})
		Expect(hasBufferPods("provider-a")).To(BeFalse())
		Expect(hasBufferPods("provider-b")).To(BeTrue())
	})
})

// bufferPodCount returns the buffer pods counted on the NodeClaim.s node.
func bufferPodCount(nodeClaimName string) int {
	e, _ := cs.NodeClaims.Get(nodeClaimName)
	return nodeclaim.BufferPodsOf(e)
}
