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
	"runtime"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterdaemonset "sigs.k8s.io/karpenter/pkg/cluster/daemonset"
)

// daemonSetFixture is a store fixture with daemonSets DaemonSets, each with a pod bound to every Node.
type daemonSetFixture struct {
	*storeFixture
	daemonSets []*appsv1.DaemonSet
	// pods are each DaemonSet's pod on each Node, by DaemonSet then Node.
	pods [][]*corev1.Pod
}

func newDaemonSetFixture(numNodes, daemonSets int) *daemonSetFixture {
	f := &daemonSetFixture{storeFixture: newStoreFixture(numNodes, 30)}
	f.ingest()
	created := time.Unix(1_700_000_000, 0)
	for d := range daemonSets {
		ds := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ds-%d", d), Namespace: "kube-system", UID: types.UID(fmt.Sprintf("ds-uid-%d", d)), Generation: 1},
			Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
				Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
				}}},
			}}},
		}
		f.version(ds)
		f.srcs.Put(ds)
		f.daemonSets = append(f.daemonSets, ds)
		var pods []*corev1.Pod
		for n, node := range f.nodes {
			pod := f.daemonPod(ds, n, node.Name, 0, created)
			f.srcs.Put(pod)
			pods = append(pods, pod)
		}
		f.pods = append(f.pods, pods)
	}
	return f
}

// daemonPod is ds's pod on the Node named nodeName, of the given generation of pods, created at created.
func (f *daemonSetFixture) daemonPod(ds *appsv1.DaemonSet, n int, nodeName string, gen int, created time.Time) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-%d-%d", ds.Name, n, gen), Namespace: ds.Namespace, UID: types.UID(fmt.Sprintf("%s-uid-%d-%d", ds.Name, n, gen)),
			CreationTimestamp: metav1.NewTime(created),
			OwnerReferences:   []metav1.OwnerReference{*metav1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))},
		},
		Spec:   corev1.PodSpec{NodeName: nodeName, Tolerations: ds.Spec.Template.Spec.Tolerations, Containers: ds.Spec.Template.Spec.Containers},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	f.version(pod)
	return pod
}

// BenchmarkClusterDaemonSetChurn churns 10 DaemonSets over 1000 Nodes: "pod" replaces a DaemonSet's pod on a Node with
// a newer one of the same requests, as a rollout does; "status" changes a DaemonSet's status, as its pods start; and
// "template" changes a DaemonSet's template, which recomputes every Node's daemon overhead.
func BenchmarkClusterDaemonSetChurn(b *testing.B) {
	b.Run("pod", func(b *testing.B) {
		f := newDaemonSetFixture(1000, 10)
		created := time.Unix(1_700_000_001, 0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			d, n := i%len(f.daemonSets), (i/len(f.daemonSets))%len(f.nodes)
			old := f.pods[d][n]
			f.srcs.Remove(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: old.Namespace, Name: old.Name}})
			next := f.daemonPod(f.daemonSets[d], n, f.nodes[n].Name, i+1, created.Add(time.Duration(i)*time.Second))
			f.srcs.Put(next)
			f.pods[d][n] = next
		}
	})
	b.Run("status", func(b *testing.B) {
		f := newDaemonSetFixture(1000, 10)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			ds := f.daemonSets[i%len(f.daemonSets)].DeepCopy()
			ds.Status.NumberReady = int32(i)
			ds.Status.CurrentNumberScheduled = int32(i)
			f.version(ds)
			f.srcs.Put(ds)
		}
	})
	b.Run("template", func(b *testing.B) {
		f := newDaemonSetFixture(1000, 10)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			d := i % len(f.daemonSets)
			ds := f.daemonSets[d].DeepCopy()
			ds.Generation++
			ds.Spec.Template.Spec.Containers = []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: *resource.NewMilliQuantity(int64(100+(i/len(f.daemonSets))%2), resource.DecimalSI)},
			}}}
			f.version(ds)
			f.srcs.Put(ds)
			f.daemonSets[d] = ds
		}
	})
}

// BenchmarkDaemonSetPods reads each of 10 DaemonSets' newest pod, one bound to every Node, as each scheduling pass,
// provisioning's or a consolidation simulation's, does (the provisioner's getDaemonSetPods); with churn, after one of
// each DaemonSet's pods was replaced by a newer one, as a node's replacement does. A read is O(DaemonSets), whatever the
// Nodes.
func BenchmarkDaemonSetPods(b *testing.B) {
	for _, churn := range []bool{false, true} {
		for _, n := range []int{1000, 5000} {
			b.Run(fmt.Sprintf("churn=%t/nodes=%d/ds=10", churn, n), func(b *testing.B) {
				f := &daemonSetFixture{storeFixture: newStoreFixture(n, 0)}
				defer f.cs.Close()
				f.ingest()
				created := time.Unix(1_700_000_000, 0)
				for d := range 10 {
					ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ds-%d", d), Namespace: "kube-system",
						UID: types.UID(fmt.Sprintf("ds-uid-%d", d)), Generation: 1}}
					f.version(ds)
					f.srcs.Put(ds)
					f.daemonSets = append(f.daemonSets, ds)
					for i, node := range f.nodes {
						f.srcs.Put(f.daemonPod(ds, i, node.Name, 0, created))
					}
				}
				runtime.GC()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if churn {
						b.StopTimer()
						node := i % n
						for _, ds := range f.daemonSets {
							f.srcs.Remove(f.daemonPod(ds, node, f.nodes[node].Name, i/n, created))
							f.srcs.Put(f.daemonPod(ds, node, f.nodes[node].Name, i/n+1, created.Add(time.Duration(i+1)*time.Second)))
						}
						b.StartTimer()
					}
					read := 0
					for _, e := range f.cs.DaemonSets.List(client.UnsafeDisableDeepCopy) {
						if clusterdaemonset.Pod(f.cs.Pods.Reader, e) == nil {
							b.Fatal("no pod")
						}
						read++
					}
					if read != len(f.daemonSets) {
						b.Fatalf("read %d DaemonSets", read)
					}
				}
			})
		}
	}
}
