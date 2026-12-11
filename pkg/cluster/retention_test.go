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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	fakecp "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// heapInuse returns the heap in use once a collection has freed what nothing retains.
func heapInuse() int64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&m)
	return int64(m.HeapInuse) //nolint:gosec // the heap in use fits an int64
}

// leastOf returns the least of several measurements. Work the process runs alongside a measurement, such as the suite's
// environment catching up under load, adds to the heap it reads, while what a store retains is in every one of them:
// the least is the closest to what the store retains.
func leastOf(measure func() int64) int64 {
	least := measure()
	for range measurements - 1 {
		least = min(least, measure())
	}
	return least
}

// measurements is how many times leastOf measures.
const measurements = 5

// claimHeldOnlyFields claims the holds of the held-only fields of the NodeClaims and the pods, as the provisioner and
// the pod metrics controller do in Register: each is kept by a DerivedField of its store's entries onto themselves,
// which a store builds only once its holds are claimed.
func claimHeldOnlyFields(f *storeFixture) {
	clusternodeclaim.NewBufferPods(f.cs.NodeClaims.Reader, clusternodeclaim.Fields.BufferPods.Holds(f.cs.NodeClaims))
	clusterpod.NewScheduling(clock.RealClock{}, f.cs.Pods.Reader, clusterpod.Fields.Scheduling.Holds(f.cs.Pods))
	clusterpod.NewProgresses(clusterpod.Fields.Progress.Holds(f.cs.Pods))
}

// Each spec measures the heap a store retains per object, after a collection, against the same objects written in
// their final version alone, each in a fixture of its own.
var _ = Describe("Retention", func() {
	It("should retain nothing of a NodeClaim's in-flight version once it launches", func() {
		// NodeClaims whose requirements name 600 published instance types, as a scale-out's do: no entry, index or
		// DerivedField input may keep the in-flight version, or anything derived from its instance types, once it
		// launches.
		const instanceTypes, nodeClaims = 600, 500
		names := make([]string, instanceTypes)
		its := make(cloudprovider.InstanceTypes, instanceTypes)
		for i := range names {
			names[i] = fmt.Sprintf("instance-type-%d", i)
			its[i] = fakecp.NewInstanceType(names[i])
		}
		ref := *test.NodeClaim().Spec.NodeClassRef
		// retained returns the heap each launched NodeClaim retains, created in flight and then launched, or launched.
		retained := func(inFlight bool) int64 {
			f := newStoreFixture(0, 0)
			f.ingest()
			claimHeldOnlyFields(f)
			f.srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
			e, _ := nodeclass.Get(f.cs.NodeClasses, ref)
			Expect(karpentercluster.Publisher(f.cs).Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: its, ObservedGeneration: 1})).To(Succeed())
			before := heapInuse()
			for i := range nodeClaims {
				nc := &v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nc-%d", i), UID: types.UID(fmt.Sprintf("nc-uid-%d", i)),
						Labels: map[string]string{v1.NodePoolLabelKey: fmt.Sprintf("pool-%d", i%10)}},
					Spec: v1.NodeClaimSpec{NodeClassRef: &ref, Requirements: []v1.NodeSelectorRequirementWithMinValues{
						{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: names},
					}},
				}
				if inFlight {
					f.version(nc)
					f.srcs.Put(nc)
					nc = nc.DeepCopy()
					nc.Spec.Requirements[0].Values = names
				}
				nc.Status.ProviderID = fmt.Sprintf("fake://%d", i)
				nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("64Gi")}
				nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
				f.version(nc)
				f.srcs.Put(nc)
			}
			n := (heapInuse() - before) / nodeClaims
			runtime.KeepAlive(f)
			return n
		}
		launched := leastOf(func() int64 { return retained(false) })
		inFlight := leastOf(func() int64 { return retained(true) })
		GinkgoWriter.Printf("HeapInuse retained per launched NodeClaim: %d B created launched, %d B created in flight\n", launched, inFlight)
		// Anything kept per instance type the NodeClaim names, 600 of them, takes over 32KB.
		Expect(inFlight-launched).To(BeNumerically("<=", 32<<10), "the heap a NodeClaim created in flight retains once launched, beyond one created launched")
	})
	It("should retain no superseded version of a pod created pending and then bound and updated", func() {
		const nodes, podsPerNode = 100, 30
		// padding makes each version of a pod large enough that one retained per pod shows over the heap's noise.
		padding := strings.Repeat("x", 16<<10)
		// retained returns the heap each pod retains, created pending and then updated, or created in its final version.
		retained := func(updated bool) int64 {
			f := newStoreFixture(nodes, 0)
			f.ingest()
			claimHeldOnlyFields(f)
			pod := func(i, j, version int) *corev1.Pod {
				p := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d-%d", i, j), Namespace: "default", UID: types.UID(fmt.Sprintf("pod-uid-%d-%d", i, j)),
						Annotations: map[string]string{"padding": strings.Clone(padding)}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
					}}}},
					Status: corev1.PodStatus{Phase: corev1.PodPending},
				}
				if version > 0 {
					p.Spec.NodeName = f.nodes[i].Name
					p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}
				}
				if version > 1 {
					p.Status.Phase = corev1.PodRunning
					p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue,
						LastProbeTime: metav1.NewTime(time.Unix(int64(version), 0))})
				}
				f.version(p)
				return p
			}
			before := heapInuse()
			for i := range nodes {
				for j := range podsPerNode {
					for version := lo.Ternary(updated, 0, 3); version <= 3; version++ {
						f.srcs.Put(pod(i, j, version))
					}
				}
			}
			n := (heapInuse() - before) / (nodes * podsPerNode)
			runtime.KeepAlive(f)
			return n
		}
		final := leastOf(func() int64 { return retained(false) })
		updated := leastOf(func() int64 { return retained(true) })
		GinkgoWriter.Printf("HeapInuse retained per pod: %d B created in its final version, %d B created pending and updated\n", final, updated)
		// A superseded version of a pod takes over 16KB.
		Expect(updated-final).To(BeNumerically("<=", 8<<10), "the heap a pod created pending and updated retains, beyond one created in its final version")
	})
})
