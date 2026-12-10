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
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/cluster/csinode"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/volumeattachment"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = ginkgo.Describe("DaemonOverhead", func() {
	var (
		srcs  *statetest.Objects
		nodes *Store
		rv    int
		// changes counts each change of a Node's entry, by its name, and writes each that moved its overhead.
		mu      sync.Mutex
		changes map[string]int
		writes  map[string]int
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
		changes, writes = map[string]int{}, map[string]int{}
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
		srcs, rv = statetest.NewObjects(), 0
		g := state.NewGate()
		pods := pod.New(g, clock.RealClock{}, srcs.Source(&corev1.Pod{}), pvc.New().Reader)
		daemonSets := daemonset.New(g, srcs.Source(&appsv1.DaemonSet{}), pods.Reader)
		nodes = New(options.ToContext(context.Background(), test.Options()), g, srcs.Source(&corev1.Node{}), pods.Reader,
			csinode.New(g, srcs.Source(&storagev1.CSINode{})).Reader, daemonSets.Reader,
			volumeattachment.New(g, srcs.Source(&storagev1.VolumeAttachment{})).Reader, nil)
		// A change of an entry that existed and still does counts, and a write of its overhead moves its version.
		overheadField := Fields.DaemonOverhead
		seen := map[string]uint64{}
		ginkgo.DeferCleanup(statetest.Notified(nodes.Source(nil), func(r reconcile.Request) {
			mu.Lock()
			defer mu.Unlock()
			e, ok := nodes.Get(r.Name, client.UnsafeDisableDeepCopy)
			version, existed := seen[r.Name]
			if !ok {
				delete(seen, r.Name)
				return
			}
			seen[r.Name] = state.VersionOf(e, overheadField)
			if !existed {
				return
			}
			changes[r.Name]++
			if seen[r.Name] != version {
				writes[r.Name]++
			}
		}))
		reset()
		for _, zone := range []string{"a", "b"} {
			put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: zone, UID: types.UID(zone), Labels: map[string]string{corev1.LabelHostname: zone, "zone": zone}}})
		}
		put(daemonSet(1, "1"))
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"))
		Expect(overhead("b")).To(BeNil(), "no DaemonSet schedules to b")
		reset()
	})
	ginkgo.It("should recompute no Node's overhead on a DaemonSet's status change", func() {
		ds := daemonSet(1, "1")
		ds.Status.NumberReady = 3
		put(ds)
		Expect(changes).To(BeEmpty(), "no Node's entry changes")
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"))
	})
	// A structural regression guard: a pod bind moves none of the Terms a DaemonSet's selector registers, its Node's
	// labels and taints, so no single mutation of the selector fails it; it fails once the overhead reads anything a bind
	// changes.
	ginkgo.It("should recompute no Node's overhead as a pod binds to it", func() {
		put(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: "p"}, Spec: corev1.PodSpec{NodeName: "a", Containers: []corev1.Container{{Name: "c"}}}})
		e, ok := nodes.Get("a")
		Expect(ok).To(BeTrue())
		Expect(e.Derived.Usage.Pods).To(Equal(1), "the pod is bound")
		Expect(writes).To(BeEmpty(), "the bind moves no Node's overhead")
	})
	ginkgo.It("should recompute only the compatible Nodes on a template change", func() {
		put(daemonSet(2, "2"))
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("2"))
		Expect(changes).To(Equal(map[string]int{"a": 1}), "the Node the DaemonSet doesn't schedule to isn't recomputed, nor written")
		Expect(writes).To(Equal(map[string]int{"a": 1}))
	})
	ginkgo.It("should move a DaemonSet's overhead with a template change, and with a Node's relabel or taint, in the Node's own write", func() {
		moved := daemonSet(2, "1")
		moved.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "b"}
		moved.Spec.Template.Spec.Tolerations = []corev1.Toleration{{Key: "tolerated", Operator: corev1.TolerationOpExists}}
		put(moved)
		Expect(overhead("a")).To(BeNil(), "the template left a")
		Expect(overhead("b").Requests.Cpu().String()).To(Equal("1"), "and joined b")
		put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "a", Labels: map[string]string{corev1.LabelHostname: "a", "zone": "b"}}})
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"), "a relabeled into the selector")
		put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "a", Labels: map[string]string{corev1.LabelHostname: "a", "zone": "b"}},
			Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: "tolerated", Effect: corev1.TaintEffectNoSchedule}}}})
		Expect(overhead("a").Requests.Cpu().String()).To(Equal("1"), "a taint the DaemonSet tolerates: re-checked, still counted once")
		put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "a", Labels: map[string]string{corev1.LabelHostname: "a", "zone": "b"}},
			Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: "dedicated", Effect: corev1.TaintEffectNoSchedule}}}})
		Expect(overhead("a")).To(BeNil(), "a taint the DaemonSet doesn't tolerate")
		put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "c", UID: "c", Labels: map[string]string{corev1.LabelHostname: "c", "zone": "b"}}})
		Expect(overhead("c").Requests.Cpu().String()).To(Equal("1"), "a new Node, counted in its own write")
	})
})
