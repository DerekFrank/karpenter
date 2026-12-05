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

package scheduling

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpopts "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Daemon Overhead Internals", func() {
	archTerm := func(arch string) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{arch}}}}
	}
	archInstanceType := func(name, arch string) *cloudprovider.InstanceType {
		return &cloudprovider.InstanceType{Name: name, Requirements: scheduling.NewRequirements(scheduling.NewRequirement(corev1.LabelArchStable, corev1.NodeSelectorOpIn, arch))}
	}
	// daemonPod is a DaemonSet's sample pod that schedules to arm64 or amd64 nodes, through two required node affinity
	// terms, which are ORed.
	daemonPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "default"},
			Spec: corev1.PodSpec{
				Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{archTerm("arm64"), archTerm("amd64")},
				}}},
				Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}}},
			},
		}
	}

	It("should count a daemon on every instance type one of its node affinity terms matches, and leave its pod unchanged", func() {
		ctx := karpopts.ToContext(context.Background(), test.Options())
		nct := &NodeClaimTemplate{Requirements: scheduling.NewRequirements(), InstanceTypeOptions: cloudprovider.InstanceTypes{
			archInstanceType("amd", "amd64"), archInstanceType("arm", "arm64"),
		}}
		pod := daemonPod()
		groups := buildDaemonOverheadGroups(ctx, nil, []*NodeClaimTemplate{nct}, []*corev1.Pod{pod})

		// The amd64 instance type matches the pod's second term only; the arm64 one, which follows it, its first.
		Expect(groups[nct]).To(HaveLen(1))
		Expect(groups[nct][0].InstanceTypes).To(HaveLen(2))
		Expect(groups[nct][0].DaemonOverhead.Cpu().String()).To(Equal("1"))
		// The pod is the pass's sample of its DaemonSet, shared by every template, instance type and existing node.
		Expect(pod).To(Equal(daemonPod()))
	})
})
