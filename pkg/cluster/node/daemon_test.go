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

package node

import (
	"context"
	"strconv"
	"sync"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = ginkgo.Describe("DaemonOverhead", func() {
	var (
		srcs  *statetest.Sources
		nodes *Store
		rv    int
		// recomputes counts each Node's overhead recomputes, by its name, and writes each change to its entry.
		mu         sync.Mutex
		recomputes map[string]int
		writes     map[string]int
	)
	put := func(objs ...client.Object) {
		for _, obj := range objs {
			rv++
			obj.SetResourceVersion(strconv.Itoa(rv))
		}
		srcs.Put(objs...)
	}
	reset := func() {
		mu.Lock()
		defer mu.Unlock()
		recomputes, writes = map[string]int{}, map[string]int{}
	}
	daemonSet := func(generation int64, cpu string) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "default", UID: "ds", Generation: generation},
			Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				NodeSelector: map[string]string{"zone": "a"},
				Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
				}}},
			}}},
		}
	}
	overhead := func(name string) *DaemonOverhead {
		ginkgo.GinkgoHelper()
		e, ok := nodes.Get(name)
		Expect(ok).To(BeTrue())
		return e.Derived.DaemonOverhead
	}
	ginkgo.BeforeEach(func() {
		srcs, rv = statetest.NewSources(), 0
		nodes = New(srcs.For(&corev1.Node{}))
		pods := pod.New(clock.RealClock{}, srcs.For(&corev1.Pod{}))
		daemonSets := daemonset.New(srcs.For(&appsv1.DaemonSet{}))
		daemonSets.DeriveLatest(pods.Reader)
		nodes.deriveDaemonOverhead(daemonSets, func(taints []corev1.Taint, labels map[string]string, templates []daemonset.Template) *DaemonOverhead {
			mu.Lock()
			recomputes[labels[corev1.LabelHostname]]++
			mu.Unlock()
			return daemonOverheadOf(taints, labels, templates)
		})
		nodes.DerivePodUsage(options.ToContext(context.Background(), test.Options()), pods, pvc.New())
		ginkgo.DeferCleanup(nodes.Subscribe(func(c state.Change[string, *corev1.Node, Derived, struct{}]) {
			if c.Existed && c.Exists && c.Old.Derived.DaemonOverhead != c.New.Derived.DaemonOverhead {
				mu.Lock()
				writes[c.Key]++
				mu.Unlock()
			}
		}))
		reset()
		for _, zone := range []string{"a", "b"} {
			put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: zone, UID: types.UID(zone), Labels: map[string]string{corev1.LabelHostname: zone, "zone": zone}}})
		}
		put(daemonSet(1, "1"))
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"))
		Expect(overhead("b").Requests.Cpu().IsZero()).To(BeTrue())
		reset()
	})
	ginkgo.It("should recompute no Node's overhead on a DaemonSet's status change", func() {
		ds := daemonSet(1, "1")
		ds.Status.NumberReady = 3
		put(ds)
		Expect(recomputes).To(BeEmpty())
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"))
	})
	ginkgo.It("should recompute no Node's overhead as a pod binds to it", func() {
		put(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: "p"}, Spec: corev1.PodSpec{NodeName: "a", Containers: []corev1.Container{{Name: "c"}}}})
		e, ok := nodes.Get("a")
		Expect(ok).To(BeTrue())
		Expect(e.Derived.Usage.Pods).To(Equal(1), "the pod is bound")
		Expect(recomputes).To(BeEmpty())
	})
	ginkgo.It("should write no Node entry on a template change that doesn't change the Node's overhead", func() {
		put(daemonSet(2, "2"))
		Expect(recomputes).To(Equal(map[string]int{"a": 1, "b": 1}), "a template change recomputes every Node")
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("2"))
		Expect(writes).To(Equal(map[string]int{"a": 1}), "the Node the DaemonSet doesn't schedule to keeps its overhead")
	})
})
