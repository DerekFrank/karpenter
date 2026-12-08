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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("DaemonSet overhead", func() {
	daemonSet := func(cpu string, selector map[string]string, tolerations ...corev1.Toleration) *appsv1.DaemonSet {
		return test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{
			NodeSelector: selector,
			Tolerations:  tolerations,
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(cpu),
			}},
		}})
	}
	// daemonPod is a pod of ds, requesting cpu, as a webhook may have mutated it to.
	daemonPod := func(ds *appsv1.DaemonSet, name, cpu string) *corev1.Pod {
		return test.Pod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ds.Namespace, OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}}},
			ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}},
		})
	}
	overheadOf := func(n *corev1.Node) *node.DaemonOverhead {
		e, _ := cs.Nodes.Get(n.Name, client.UnsafeDisableDeepCopy)
		return e.Derived.DaemonOverhead
	}
	// expectOverhead waits for each Node's overhead to count cpu and pods, as resources.RequestsForPods counts them.
	expectOverhead := func(cpu string, pods int64, nodes ...*corev1.Node) {
		GinkgoHelper()
		for _, n := range nodes {
			Eventually(func(g Gomega) {
				// A Node no DaemonSet schedules to holds none, which For reads as zero pods.
				o := overheadOf(n).For(false)
				g.Expect(o.Cpu().Cmp(resource.MustParse(cpu))).To(BeZero(), "Node %s overhead %v, want cpu %s", n.Name, o, cpu)
				g.Expect(o.Pods().Value()).To(Equal(pods), "Node %s overhead %v, want %d pods", n.Name, o, pods)
			}).Should(Succeed())
		}
	}
	// expectKept expects each Node's overhead to stay the one it holds, unwritten: the node package's specs count recomputes.
	expectKept := func(was map[string]*node.DaemonOverhead, nodes ...*corev1.Node) {
		GinkgoHelper()
		Consistently(func(g Gomega) {
			for _, n := range nodes {
				g.Expect(overheadOf(n)).To(BeIdenticalTo(was[n.Name]), "Node %s's overhead was written", n.Name)
			}
		}, 500*time.Millisecond).Should(Succeed())
	}
	overheads := func(nodes ...*corev1.Node) map[string]*node.DaemonOverhead {
		m := map[string]*node.DaemonOverhead{}
		for _, n := range nodes {
			m[n.Name] = overheadOf(n)
		}
		return m
	}
	latestOf := func(ds *appsv1.DaemonSet) daemonset.Latest {
		e, _ := cs.DaemonSets.Get(client.ObjectKeyFromObject(ds), client.UnsafeDisableDeepCopy)
		return e.Derived.Latest
	}

	var gpu, plain, tainted *corev1.Node
	BeforeEach(func() {
		gpu = test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"accelerator": "gpu"}}})
		plain = test.Node()
		tainted = test.Node(test.NodeOptions{Taints: []corev1.Taint{{Key: "dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}}})
		ExpectApplied(ctx, env.Client, gpu, plain, tainted)
		// The API server taints a new Node not-ready, which the DaemonSets' templates don't tolerate: the spec's Nodes
		// are ready, with their own taints.
		for _, n := range []*corev1.Node{gpu, plain, tainted} {
			n.Spec.Taints = lo.Reject(n.Spec.Taints, func(t corev1.Taint, _ int) bool { return t.Key == corev1.TaintNodeNotReady })
		}
		ExpectApplied(ctx, env.Client, gpu, plain, tainted)
	})

	It("should count on each Node the DaemonSets that schedule to it by its labels and taints", func() {
		all := daemonSet("1", nil)
		gpus := daemonSet("2", map[string]string{"accelerator": "gpu"})
		tolerant := daemonSet("4", nil, corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpExists})
		ExpectApplied(ctx, env.Client, all, gpus, tolerant)
		expectOverhead("7", 3, gpu)
		expectOverhead("5", 2, plain)
		expectOverhead("4", 1, tainted)
	})
	It("should recompute every Node's overhead correctly as a DaemonSet is added, changes its template and is removed", func() {
		expectOverhead("0", 0, gpu, plain, tainted)
		ds := daemonSet("1", nil)
		ExpectApplied(ctx, env.Client, ds)
		expectOverhead("1", 1, gpu, plain)
		expectOverhead("0", 0, tainted)

		// A template change that selects the GPU Node alone, and tolerates the taint.
		ds.Spec.Template.Spec.NodeSelector = map[string]string{"accelerator": "gpu"}
		ds.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("3")
		ExpectApplied(ctx, env.Client, ds)
		expectOverhead("3", 1, gpu)
		expectOverhead("0", 0, plain, tainted)
		ds.Spec.Template.Spec.NodeSelector = nil
		ds.Spec.Template.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
		ExpectApplied(ctx, env.Client, ds)
		expectOverhead("3", 1, gpu, plain, tainted)

		ExpectDeleted(ctx, env.Client, ds)
		expectOverhead("0", 0, gpu, plain, tainted)
	})
	It("should keep every Node's overhead on a DaemonSet's status change", func() {
		ds := daemonSet("1", nil)
		ExpectApplied(ctx, env.Client, ds)
		expectOverhead("1", 1, gpu, plain)
		was := overheads(gpu, plain, tainted)

		ds.Status.DesiredNumberScheduled, ds.Status.CurrentNumberScheduled, ds.Status.NumberReady = 3, 2, 1
		ExpectApplied(ctx, env.Client, ds)
		e, _ := cs.DaemonSets.Get(client.ObjectKeyFromObject(ds), client.UnsafeDisableDeepCopy)
		Expect(e.Object.Status.NumberReady).To(BeNumerically("==", 1), "the store holds the status change")
		expectKept(was, gpu, plain, tainted)
	})
	It("should keep every Node's overhead as a pod binds to it", func() {
		ds := daemonSet("1", nil)
		ExpectApplied(ctx, env.Client, ds)
		first := daemonPod(ds, "a", "1")
		ExpectApplied(ctx, env.Client, first)
		Eventually(func() int { return latestOf(ds).N }).Should(Equal(1))
		expectOverhead("1", 1, gpu, plain)
		was := overheads(gpu, plain, tainted)

		// A pod of no DaemonSet arrives and binds, and another DaemonSet pod of the same requests arrives as the first binds:
		// whichever Latest samples, its requests are the same.
		other := test.Pod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}})
		another := daemonPod(ds, "0", "1")
		ExpectApplied(ctx, env.Client, other, another)
		ExpectManualBinding(ctx, env.Client, other, plain)
		ExpectManualBinding(ctx, env.Client, first, plain)
		Eventually(func(g Gomega) {
			e, _ := cs.Nodes.Get(plain.Name, client.UnsafeDisableDeepCopy)
			g.Expect(e.Derived.Usage.Pods).To(Equal(2))
		}).Should(Succeed())
		expectKept(was, gpu, plain, tainted)
	})
	It("should count a newer DaemonSet pod's requests, and keep the latest pod's once it's deleted, until a newer one arrives", func() {
		ds := daemonSet("1", nil)
		ExpectApplied(ctx, env.Client, ds)
		expectOverhead("1", 1, plain)

		// A webhook mutated the pods' requests: the newest pod's count, not the template's. Pods created within one
		// second order by name.
		first := daemonPod(ds, "a", "2")
		ExpectApplied(ctx, env.Client, first)
		expectOverhead("2", 1, gpu, plain)
		newer := daemonPod(ds, "b", "3")
		ExpectApplied(ctx, env.Client, newer)
		expectOverhead("3", 1, gpu, plain)
		Eventually(func() int { return latestOf(ds).N }).Should(Equal(2))

		ExpectDeleted(ctx, env.Client, newer)
		Eventually(func() int { return latestOf(ds).N }).Should(Equal(1))
		Expect(latestOf(ds).Pod.Name).To(Equal("b"), "the deleted pod is still the sample")
		expectOverhead("3", 1, gpu, plain)

		newest := daemonPod(ds, "c", "5")
		ExpectApplied(ctx, env.Client, newest)
		expectOverhead("5", 1, gpu, plain)

		// With no pods, the template's requests count again.
		ExpectDeleted(ctx, env.Client, first, newest)
		Eventually(func() daemonset.Latest { return latestOf(ds) }).Should(Equal(daemonset.Latest{}))
		expectOverhead("1", 1, gpu, plain)
	})
})
