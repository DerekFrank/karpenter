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

package daemonset

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/scheduling"
)

var _ = ginkgo.Describe("Template", func() {
	daemonSet := func(name string, generation int64, cpu string) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name), Generation: generation},
			Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}},
			}}}}},
		}
	}
	templateOfDaemonSet := func(ds *appsv1.DaemonSet, latest Latest) Template {
		return TemplateOf(types.NamespacedName{Namespace: ds.Namespace, Name: ds.Name}, Entry{Object: ds, Derived: Derived{Latest: latest}})
	}
	ginkgo.It("should schedule like another Template only with the same tolerations, node selector and affinity", func() {
		ds := daemonSet("a", 1, "1")
		Expect(templateOfDaemonSet(ds, Latest{}).SchedulesLike(templateOfDaemonSet(daemonSet("a", 1, "2"), Latest{}))).To(BeTrue(),
			"one generation: the same spec")
		requests := daemonSet("b", 2, "2")
		Expect(templateOfDaemonSet(ds, Latest{}).SchedulesLike(templateOfDaemonSet(requests, Latest{}))).To(BeTrue(), "another DaemonSet, compared semantically: only the requests differ")
		selector := daemonSet("a", 2, "1")
		selector.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		Expect(templateOfDaemonSet(ds, Latest{}).SchedulesLike(templateOfDaemonSet(selector, Latest{}))).To(BeFalse(), "a new node selector")
		tolerations := daemonSet("a", 2, "1")
		tolerations.Spec.Template.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
		Expect(templateOfDaemonSet(ds, Latest{}).SchedulesLike(templateOfDaemonSet(tolerations, Latest{}))).To(BeFalse(), "new tolerations")
		sampled := Latest{Pod: types.NamespacedName{Namespace: "default", Name: "p"}, Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}
		Expect(templateOfDaemonSet(ds, Latest{}).SchedulesLike(templateOfDaemonSet(ds, sampled))).To(BeFalse(),
			"a sampled pod tolerates what the DaemonSet controller adds")
	})
	ginkgo.It("should compare Templates by their template and Latest's requests, not their status", func() {
		ds := daemonSet("a", 1, "1")
		status := ds.DeepCopy()
		status.Status.NumberReady = 3
		Expect(templateOfDaemonSet(ds, Latest{}).Equal(templateOfDaemonSet(status, Latest{}))).To(BeTrue())
		Expect(templateOfDaemonSet(ds, Latest{}).Equal(templateOfDaemonSet(daemonSet("a", 2, "2"), Latest{}))).To(BeFalse())
		// Without a generation, as the API server always sets one, the templates compare semantically.
		Expect(templateOfDaemonSet(daemonSet("a", 0, "1"), Latest{}).Equal(templateOfDaemonSet(daemonSet("a", 0, "1"), Latest{}))).To(BeTrue())
		Expect(templateOfDaemonSet(daemonSet("a", 0, "1"), Latest{}).Equal(templateOfDaemonSet(daemonSet("a", 0, "2"), Latest{}))).To(BeFalse())
		sampled := Latest{Pod: types.NamespacedName{Namespace: "default", Name: "p"}, Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}, N: 1}
		Expect(templateOfDaemonSet(ds, Latest{}).Equal(templateOfDaemonSet(ds, sampled))).To(BeFalse())
		other := sampled
		other.Pod.Name, other.N = "q", 2
		Expect(templateOfDaemonSet(ds, sampled).Equal(templateOfDaemonSet(ds, other))).To(BeTrue(), "another pod of the same requests")
	})
	ginkgo.It("should schedule by the template, and count Latest's requests and tolerate as the DaemonSet controller's pods do while it samples one", func() {
		ds := daemonSet("a", 1, "1")
		ds.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		unschedulable := []corev1.Taint{{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule}}
		zoneA := map[string]string{"zone": "a"}
		zoneB := map[string]string{"zone": "b"}

		template := templateOfDaemonSet(ds, Latest{})
		requests := template.Requests()
		Expect(requests.Cpu().String()).To(Equal("1"))
		Expect(requests.Pods().Value()).To(BeNumerically("==", 1))
		Expect(template.Schedules(nil, zoneA)).To(BeTrue())
		Expect(template.Schedules(nil, zoneB)).To(BeFalse())
		Expect(template.Schedules(unschedulable, zoneA)).To(BeFalse(), "the template doesn't tolerate a cordoned node")

		sampled := templateOfDaemonSet(ds, Latest{Pod: types.NamespacedName{Namespace: "default", Name: "p"}, Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}, N: 1})
		requests = sampled.Requests()
		Expect(requests.Cpu().String()).To(Equal("2"))
		Expect(sampled.Schedules(unschedulable, zoneA)).To(BeTrue(), "the DaemonSet controller's pods tolerate a cordoned node")
		Expect(sampled.Schedules(nil, zoneB)).To(BeFalse())
		Expect(ds.Spec.Template.Spec.Tolerations).To(BeEmpty(), "the template is the store's, unchanged")
	})
	ginkgo.It("should match labels as the requirements of the labels are compatible, without allocating", func() {
		labelSets := []map[string]string{
			nil,
			{"zone": "a"},
			{"zone": "b", "arch": "amd64"},
			{"zone": "a", "arch": "arm64", "size": "5"},
		}
		requirement := func(key string, op corev1.NodeSelectorOperator, values ...string) corev1.NodeSelectorRequirement {
			return corev1.NodeSelectorRequirement{Key: key, Operator: op, Values: values}
		}
		requirementSets := [][]corev1.NodeSelectorRequirement{
			nil,
			{requirement("zone", corev1.NodeSelectorOpIn, "a")},
			{requirement("zone", corev1.NodeSelectorOpNotIn, "a")},
			{requirement("zone", corev1.NodeSelectorOpExists)},
			{requirement("zone", corev1.NodeSelectorOpDoesNotExist)},
			{requirement("arch", corev1.NodeSelectorOpIn, "amd64", "arm64"), requirement("zone", corev1.NodeSelectorOpIn, "a")},
			{requirement("missing", corev1.NodeSelectorOpNotIn, "x")},
			{requirement("missing", corev1.NodeSelectorOpIn, "x")},
			{requirement("size", corev1.NodeSelectorOpGt, "3")},
			{requirement("size", corev1.NodeSelectorOpLt, "3")},
		}
		for _, labels := range labelSets {
			for _, rs := range requirementSets {
				r := scheduling.NewNodeSelectorRequirements(rs...)
				want := scheduling.NewLabelRequirements(labels).Compatible(r) == nil
				Expect(LabelsCompatible(labels, r)).To(Equal(want), "labels %v, requirements %v", labels, r)
			}
		}
		ds := daemonSet("a", 1, "1")
		ds.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		template := templateOfDaemonSet(ds, Latest{})
		labels := map[string]string{"zone": "a", "arch": "amd64"}
		taints := []corev1.Taint{{Key: "dedicated", Effect: corev1.TaintEffectPreferNoSchedule}}
		Expect(template.Schedules(taints, labels)).To(BeTrue())
		Expect(testing.AllocsPerRun(100, func() { template.Schedules(taints, labels) })).To(BeZero())
	})
})
