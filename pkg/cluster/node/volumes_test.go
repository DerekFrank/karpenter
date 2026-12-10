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

	"github.com/awslabs/operatorpkg/state"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/cluster/csinode"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/volumeattachment"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = ginkgo.Describe("Volumes", func() {
	var (
		srcs  *statetest.Objects
		nodes *Store
		pvcs  *pvc.Store
		rv    int
		// changes counts each change of a pod's entry, by its name.
		mu      sync.Mutex
		changes map[string]int
	)
	claim := func(name string) types.NamespacedName { return types.NamespacedName{Namespace: "default", Name: name} }
	mounting := func(name string, claims ...string) *corev1.Pod {
		rv++
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name), ResourceVersion: strconv.Itoa(rv)},
			Spec: corev1.PodSpec{NodeName: "n", Containers: []corev1.Container{{Name: "c"}}}}
		for _, c := range claims {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: c, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: c}}})
		}
		return p
	}
	volumes := func() map[Volume]int {
		ginkgo.GinkgoHelper()
		e, ok := nodes.Get("n")
		Expect(ok).To(BeTrue())
		return e.Derived.Usage.Volumes
	}
	ginkgo.BeforeEach(func() {
		srcs, rv, changes = statetest.NewObjects(), 0, map[string]int{}
		pvcs = pvc.New()
		g := state.NewGate()
		pods := pod.New(g, clock.RealClock{}, srcs.Source(&corev1.Pod{}), pvcs.Reader)
		nodes = New(options.ToContext(context.Background(), test.Options()), g, srcs.Source(&corev1.Node{}), pods.Reader,
			csinode.New(g, srcs.Source(&storagev1.CSINode{})).Reader, daemonset.New(g, srcs.Source(&appsv1.DaemonSet{}), pods.Reader).Reader,
			volumeattachment.New(g, srcs.Source(&storagev1.VolumeAttachment{})).Reader, nil)
		ginkgo.DeferCleanup(statetest.Notified(pods.Source(nil), func(r reconcile.Request) {
			mu.Lock()
			defer mu.Unlock()
			changes[r.Name]++
		}))
		srcs.Put(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", UID: "n"}})
	})
	ginkgo.It("should carry a resolved PVC's driver to a pod that mounts it later, in the pod's own write", func() {
		pvcs.Feed(claim("a"), pvc.Driver{Driver: "csi", Resolved: true})
		srcs.Put(mounting("p", "a"))
		Expect(changes).To(Equal(map[string]int{"p": 1}), "the pod's driver is on its first write")
		Expect(volumes()).To(Equal(map[Volume]int{{PVC: claim("a"), Driver: "csi"}: 1}))
		srcs.Put(mounting("p", "b"))
		Expect(volumes()).To(Equal(map[Volume]int{{PVC: claim("b")}: 1}), "the pod stopped mounting a, and b isn't resolved")
	})
	ginkgo.It("should move only the pods that mount a PVC on its driver's change", func() {
		srcs.Put(mounting("p", "a"), mounting("q", "b"))
		Expect(volumes()).To(Equal(map[Volume]int{{PVC: claim("a")}: 1, {PVC: claim("b")}: 1}))
		changes = map[string]int{}
		pvcs.Feed(claim("a"), pvc.Driver{Driver: "csi", Resolved: true})
		Expect(changes).To(Equal(map[string]int{"p": 1}), "q doesn't mount a")
		Expect(volumes()).To(Equal(map[Volume]int{{PVC: claim("a"), Driver: "csi"}: 1, {PVC: claim("b")}: 1}))
		pvcs.Feed(claim("a"), pvc.Driver{})
		Expect(volumes()).To(Equal(map[Volume]int{{PVC: claim("a")}: 1, {PVC: claim("b")}: 1}), "once the driver is dropped")
	})
})
