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

package resources_test

import (
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	resourcehelper "k8s.io/component-helpers/resource"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

func TestResources(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Resources")
}

var _ = Describe("Resources", func() {
	Context("Resource Calculations", func() {
		It("should calculate resource requests based off of the sum of containers and sidecarContainers", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
				},
				InitContainers: []v1.Container{
					{
						RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("2Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("2Gi")},
						},
					},
				},
			})
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("3"),
				v1.ResourceMemory: resource.MustParse("3Gi"),
			})
			ExpectResources(podResources.Limits, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("3"),
				v1.ResourceMemory: resource.MustParse("3Gi"),
			})
		})
		It("should calculate resource requests based off of containers, sidecarContainers, initContainers, and overhead", func() {
			pod := test.Pod(test.PodOptions{
				Overhead: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("5"),
					v1.ResourceMemory: resource.MustParse("1Gi"),
				},
				ResourceRequirements: v1.ResourceRequirements{
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
				},
				InitContainers: []v1.Container{
					{
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
						},
					},
					{
						RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						},
					},
				},
			})
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("10"),
				v1.ResourceMemory: resource.MustParse("5Gi"),
			})
			ExpectResources(podResources.Limits, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("10"),
				v1.ResourceMemory: resource.MustParse("5Gi"),
			})
		})
		It("should calculate resource requests when there is an initContainer after a sidecarContainer that exceeds container resource requests", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
				},
				InitContainers: []v1.Container{
					{
						RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
						},
					},
					{
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
						},
					},
				},
			})
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("14"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
			ExpectResources(podResources.Limits, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("14"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
		})
		It("should calculate resource requests when there is an initContainer after a sidecarContainer that doesn't exceed container resource requests", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
				},

				InitContainers: []v1.Container{
					{
						RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
						},
					},
					{
						Resources: v1.ResourceRequirements{
							Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
						},
					},
				},
			})
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("6"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
			ExpectResources(podResources.Limits, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("6"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
		})
		Context("Multiple SidecarContainers", func() {
			It("should calculate resource requests when there is an initContainer after multiple sidecarContainers that exceeds container resource requests", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("20"), v1.ResourceMemory: resource.MustParse("20Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("20"), v1.ResourceMemory: resource.MustParse("20Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("31"),
					v1.ResourceMemory: resource.MustParse("31Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("31"),
					v1.ResourceMemory: resource.MustParse("31Gi"),
				})
			})
			It("should calculate resource requests when there is an initContainer after multiple sidecarContainers that doesn't exceed container resource requests", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("14Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("14Gi"),
				})
			})
			It("should calculate resource requests with multiple sidecarContainers when the first initContainer exceeds the sum of all sidecarContainers and container resource requests", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},
					InitContainers: []v1.Container{
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("25"), v1.ResourceMemory: resource.MustParse("25Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("25"), v1.ResourceMemory: resource.MustParse("25Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("25"),
					v1.ResourceMemory: resource.MustParse("25Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("25"),
					v1.ResourceMemory: resource.MustParse("25Gi"),
				})
			})
			It("should calculate resource requests with multiple interspersed sidecarContainers and initContainers", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},

					InitContainers: []v1.Container{
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
							},
						},

						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("10"),
					v1.ResourceMemory: resource.MustParse("10Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("10"),
					v1.ResourceMemory: resource.MustParse("10Gi"),
				})
			})

		})
		Context("Unequal Resource Requests", func() {
			It("should calculate resource requests when the first initContainer exceeds cpu for sidecarContainers and containers but not memory", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},
					InitContainers: []v1.Container{
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("25"), v1.ResourceMemory: resource.MustParse("4Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("25"), v1.ResourceMemory: resource.MustParse("4Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("25"),
					v1.ResourceMemory: resource.MustParse("9Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("25"),
					v1.ResourceMemory: resource.MustParse("9Gi"),
				})
			})
			It("should calculate resource requests when the first initContainer exceeds memory for sidecarContainers and containers but not cpu", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
					},
					InitContainers: []v1.Container{
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("25Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("25Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("5"), v1.ResourceMemory: resource.MustParse("5Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("9"),
					v1.ResourceMemory: resource.MustParse("25Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("9"),
					v1.ResourceMemory: resource.MustParse("25Gi"),
				})
			})
			It("should calculate resource requests when there is an initContainer after a sidecarContainer that exceeds cpu for containers but not memory", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("4Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("4Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("6Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("6Gi"),
				})
			})
			It("should calculate resource requests when there is an initContainer after a sidecarContainer that exceeds memory for containers but not cpu", func() {
				pod := test.Pod(test.PodOptions{
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("2Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
							},
						},
						{
							Resources: v1.ResourceRequirements{
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("4Gi")},
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("4Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("6Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("14"),
					v1.ResourceMemory: resource.MustParse("6Gi"),
				})
			})
		})
		Context("Pod Level Resources", func() {
			It("should calculate resource requests when the pod level resources is specified", func() {
				pod := test.Pod(test.PodOptions{
					PodResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("4Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
					},
					ResourceRequirements: v1.ResourceRequirements{
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("3Gi")},
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("2"),
					v1.ResourceMemory: resource.MustParse("2Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("4"),
					v1.ResourceMemory: resource.MustParse("4Gi"),
				})
			})
			It("should calculate resource requests when only the pod level resources request is specified", func() {
				pod := test.Pod(test.PodOptions{
					PodResourceRequirements: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("2Gi")},
					},
					ResourceRequirements: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("2"),
					v1.ResourceMemory: resource.MustParse("2Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("2"),
					v1.ResourceMemory: resource.MustParse("2Gi"),
				})
			})
			It("should calculate resource requests when the pod level resources requests is defaulted from limits", func() {
				pod := test.Pod(test.PodOptions{
					PodResourceRequirements: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("10Gi")}, // simulate the API server’s defaulting from limits
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("10"), v1.ResourceMemory: resource.MustParse("10Gi")},
					},
					ResourceRequirements: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
						Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
					},
					InitContainers: []v1.Container{
						{
							RestartPolicy: lo.ToPtr(v1.ContainerRestartPolicyAlways),
							Resources: v1.ResourceRequirements{
								Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
								Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
							},
						},
					},
				})
				podResources := resources.Ceiling(pod)
				ExpectResources(podResources.Requests, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("10"),
					v1.ResourceMemory: resource.MustParse("10Gi"),
				})
				ExpectResources(podResources.Limits, v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("10"),
					v1.ResourceMemory: resource.MustParse("10Gi"),
				})
			})
		})
		It("should request what PodRequests with the status resources does, whatever the pod's statuses", func() {
			r := rand.New(rand.NewSource(1)) //nolint:gosec // deterministic seed for reproducible test inputs
			list := func() v1.ResourceList {
				l := v1.ResourceList{}
				for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory, "example.com/gpu"} {
					if r.Intn(3) > 0 {
						l[name] = *resource.NewQuantity(int64(r.Intn(4)), resource.DecimalSI)
					}
				}
				return lo.Ternary(len(l) == 0 && r.Intn(2) == 0, nil, l)
			}
			// status is a container's status resources: none, the spec's requests, or another list.
			status := func(spec v1.ResourceList) v1.ResourceList {
				switch r.Intn(3) {
				case 0:
					return nil
				case 1:
					return spec.DeepCopy()
				}
				return list()
			}
			for range 5000 {
				pod := &v1.Pod{}
				for i := range 1 + r.Intn(3) {
					pod.Spec.Containers = append(pod.Spec.Containers, v1.Container{Name: fmt.Sprintf("c%d", i), Resources: v1.ResourceRequirements{Requests: list()}})
				}
				for i := range r.Intn(3) {
					pod.Spec.InitContainers = append(pod.Spec.InitContainers, v1.Container{Name: fmt.Sprintf("i%d", i),
						RestartPolicy: lo.Ternary(r.Intn(2) == 0, lo.ToPtr(v1.ContainerRestartPolicyAlways), nil), Resources: v1.ResourceRequirements{Requests: list()}})
				}
				for _, c := range append(slices.Clone(pod.Spec.Containers), pod.Spec.InitContainers...) {
					if r.Intn(4) == 0 {
						continue
					}
					cs := v1.ContainerStatus{Name: c.Name, AllocatedResources: status(c.Resources.Requests)}
					if requests := status(c.Resources.Requests); requests != nil || r.Intn(2) == 0 {
						cs.Resources = &v1.ResourceRequirements{Requests: requests}
					}
					if r.Intn(2) == 0 {
						pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, cs)
					} else {
						pod.Status.InitContainerStatuses = append(pod.Status.InitContainerStatuses, cs)
					}
				}
				if r.Intn(4) == 0 {
					pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Reason: lo.Ternary(r.Intn(2) == 0, v1.PodReasonInfeasible, v1.PodReasonDeferred)}}
				}
				if r.Intn(4) == 0 {
					pod.Spec.Overhead = list()
				}
				if r.Intn(2) == 0 {
					pod.Spec.InitContainers = nil
				}
				for i := range pod.Spec.Containers {
					pod.Spec.Containers[i].Resources.Limits = list()
				}
				want := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{UseStatusResources: true})
				got := resources.Ceiling(pod).Requests
				Expect(lo.Keys(got)).To(ConsistOf(lo.Keys(want)), "%v", pod)
				for name, q := range want {
					g := got[name]
					Expect(g.Cmp(q)).To(Equal(0), "%v", pod)
				}
				// CeilingLists holds Ceiling's nonzero quantities, but for the one it skips.
				requests, limits := resources.CeilingLists(pod, v1.ResourceMemory)
				Expect(requests.Equal(resources.ListOf(got, v1.ResourceMemory))).To(BeTrue(), "%v", pod)
				Expect(limits.Equal(resources.ListOf(resources.Ceiling(pod).Limits, v1.ResourceMemory))).To(BeTrue(), "%v", pod)
			}
		})
	})
	Context("MaxResources", func() {
		It("should return empty list for no inputs", func() {
			result := resources.MaxResources()
			Expect(result).To(BeEmpty())
		})
		It("should return the same list for a single input", func() {
			result := resources.MaxResources(v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("2"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("2")))
			Expect(result[v1.ResourceMemory]).To(Equal(resource.MustParse("4Gi")))
		})
		It("should return the maximum of each resource across multiple lists", func() {
			result := resources.MaxResources(
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("4Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("2Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("8Gi")},
			)
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("3")))
			Expect(result[v1.ResourceMemory]).To(Equal(resource.MustParse("8Gi")))
		})
		It("should include resources that only appear in some lists", func() {
			result := resources.MaxResources(
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
				v1.ResourceList{v1.ResourceMemory: resource.MustParse("2Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")},
			)
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("3")))
			Expect(result[v1.ResourceMemory]).To(Equal(resource.MustParse("2Gi")))
		})
	})
	Context("MinResources", func() {
		It("should return empty list for no inputs", func() {
			result := resources.MinResources()
			Expect(result).To(BeEmpty())
		})
		It("should return the same list for a single input", func() {
			result := resources.MinResources(v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("2"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("2")))
			Expect(result[v1.ResourceMemory]).To(Equal(resource.MustParse("4Gi")))
		})
		It("should return the minimum of each resource across multiple lists", func() {
			result := resources.MinResources(
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("6Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("3"), v1.ResourceMemory: resource.MustParse("1Gi")},
			)
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("2")))
			Expect(result[v1.ResourceMemory]).To(Equal(resource.MustParse("1Gi")))
		})
		It("should only include resources present in all lists", func() {
			result := resources.MinResources(
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("4Gi")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")},
				v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
			)
			Expect(result[v1.ResourceCPU]).To(Equal(resource.MustParse("1")))
			Expect(result).ToNot(HaveKey(v1.ResourceMemory))
		})
	})
	Context("UseStatusResources", func() {
		It("should use allocatedResources when higher than spec requests (resize-down in progress)", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("512Mi")},
				},
			})
			pod.Status.ContainerStatuses = []v1.ContainerStatus{{
				Name:               pod.Spec.Containers[0].Name,
				AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse("6"), v1.ResourceMemory: resource.MustParse("2Gi")},
				Resources: &v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("512Mi")},
				},
			}}
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("6"),
				v1.ResourceMemory: resource.MustParse("2Gi"),
			})
		})
		It("should use spec requests when higher than allocatedResources (resize-up in progress)", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("8"), v1.ResourceMemory: resource.MustParse("4Gi")},
				},
			})
			pod.Status.ContainerStatuses = []v1.ContainerStatus{{
				Name:               pod.Spec.Containers[0].Name,
				AllocatedResources: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2"), v1.ResourceMemory: resource.MustParse("1Gi")},
				Resources: &v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("8"), v1.ResourceMemory: resource.MustParse("4Gi")},
				},
			}}
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("8"),
				v1.ResourceMemory: resource.MustParse("4Gi"),
			})
		})
		It("should use spec requests when allocatedResources is not set (no resize)", func() {
			pod := test.Pod(test.PodOptions{
				ResourceRequirements: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("2Gi")},
				},
			})
			podResources := resources.Ceiling(pod)
			ExpectResources(podResources.Requests, v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("4"),
				v1.ResourceMemory: resource.MustParse("2Gi"),
			})
		})
	})
})

var _ = Describe("Resources contribution", func() {
	list := func(cpu, memory string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(memory)}
	}
	It("should keep the contribution laws", func() {
		for _, base := range []resources.Resources{nil, resources.Resources(list("8", "8Gi")), {v1.ResourceCPU: resource.MustParse("1")}} {
			statetest.ExpectContribution(GinkgoT(), base, resources.Resources(list("2", "1Gi")), resources.Resources(list("4", "1Gi")))
			statetest.ExpectContribution(GinkgoT(), base, resources.Resources(list("2", "1Gi")), resources.Resources(nil))
			statetest.ExpectContribution(GinkgoT(), base, resources.Resources{v1.ResourcePods: resource.MustParse("1")}, resources.Resources(list("1", "1Gi")))
		}
		held := resources.Resources(lo.Assign(list("8", "8Gi"), v1.ResourceList{resources.Node: resource.MustParse("1")}))
		for _, real := range []resources.Resources{
			resources.Resources(lo.Assign(list("2", "1Gi"), v1.ResourceList{resources.Node: resource.MustParse("1")})),
			resources.Resources(list("2", "1Gi")),
			{v1.ResourcePods: resource.MustParse("1")},
		} {
			Expect(real.Covers(held)).To(BeTrue(), "%v counts launched capacity, which covers the hold, however little", real)
		}
		for _, real := range []resources.Resources{nil, {}} {
			Expect(real.Covers(held)).To(BeTrue(), "%v counts nothing, and never will, which covers the hold", real)
		}
		Expect(resources.Resources{resources.Node: resource.MustParse("1")}.Covers(held)).To(BeFalse(), "a node without launched capacity covered the hold")
	})
	It("should drop the resources it sums to zero, and leave the field it gets intact", func() {
		f := list("2", "1Gi")
		Expect(resources.Resources(nil).UpdateList(f, resources.Resources(list("2", "1Gi")))).To(BeNil(), "the last contribution leaving")
		Expect(f).To(Equal(list("2", "1Gi")), "the field the removal got")
		got := resources.Resources{v1.ResourceCPU: resource.MustParse("1")}.UpdateList(f, resources.Resources{v1.ResourceCPU: resource.MustParse("2")})
		ExpectResources(got, v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")})
		Expect(f).To(Equal(list("2", "1Gi")), "the field Update got")
		same := resources.Resources(list("4", "1Gi")).UpdateList(f, resources.Resources(list("4000m", "1024Mi")))
		Expect(same).To(HaveLen(len(f)), "an equal contribution in another form")
		Expect(reflect.ValueOf(same).Pointer()).To(Equal(reflect.ValueOf(f).Pointer()), "an equal contribution in another form leaves the field as is")
	})
	It("should compare by quantity, an empty list being equal to none", func() {
		Expect(resources.Resources(list("1", "1Gi")).Equal(resources.Resources(list("1000m", "1024Mi")))).To(BeTrue())
		Expect(resources.Resources(list("1", "1Gi")).Equal(resources.Resources(list("2", "1Gi")))).To(BeFalse())
		Expect(resources.Resources{}.Equal(nil)).To(BeTrue())
	})
})

var _ = Describe("List", func() {
	q := resource.MustParse
	It("should hold a ResourceList's nonzero quantities sorted, without the one it skips", func() {
		l := resources.ListOf(v1.ResourceList{v1.ResourceMemory: q("1Gi"), v1.ResourceCPU: q("1"), v1.ResourcePods: q("1"), "zero": q("0")}, v1.ResourcePods)
		Expect(l).To(HaveLen(2))
		Expect(l[0].Name).To(Equal(v1.ResourceCPU))
		Expect(l[1].Name).To(Equal(v1.ResourceMemory))
		Expect(resources.ListOf(v1.ResourceList{"zero": q("0")}, "")).To(BeNil())
		Expect(l.Cpu().String()).To(Equal("1"))
		Expect(resources.List(nil).Cpu().String()).To(Equal("0"))
		Expect(l.ResourceList(2)).To(Equal(v1.ResourceList{v1.ResourceCPU: q("1"), v1.ResourceMemory: q("1Gi"), v1.ResourcePods: *resource.NewQuantity(2, resource.DecimalExponent)}))
	})
	It("should keep the contribution laws", func() {
		of := func(cpu, gpu string) resources.List {
			return resources.ListOf(v1.ResourceList{v1.ResourceCPU: q(cpu), "gpu": q(gpu)}, "")
		}
		equal := func(a, b resources.List) bool { return a.Equal(b) }
		for _, base := range []resources.List{nil, of("3", "0"), of("0", "2")} {
			statetest.ExpectContributionWith(GinkgoT(), equal, base, of("1", "0"), of("0", "1"))
			statetest.ExpectContributionWith(GinkgoT(), equal, base, of("1", "1"), of("2", "1"))
		}
		f := of("1", "1").Update(nil, nil)
		Expect(f.Update(f, f)).To(Equal(f), "an equal contribution returns the field itself")
		Expect(resources.List(nil).Update(f, of("1", "1"))).To(BeNil(), "the field is nil once its quantities all leave")
	})
})

var _ = Describe("Ref", func() {
	q := resource.MustParse
	It("should keep the contribution laws, counting one Node in place of the list's", func() {
		ref := func(cpu string, node bool) resources.Ref {
			return resources.Ref{List: v1.ResourceList{v1.ResourceCPU: q(cpu), resources.Node: q("5")}, Node: node}
		}
		for _, base := range []v1.ResourceList{nil, {v1.ResourceCPU: q("2")}} {
			statetest.ExpectContribution(GinkgoT(), base, ref("1", true), ref("2", false))
			statetest.ExpectContribution(GinkgoT(), base, ref("1", true), resources.Ref{})
		}
		Expect(resources.Resources(ref("1", true).Update(nil, resources.Ref{})).Equal(resources.Resources{v1.ResourceCPU: q("1"), resources.Node: q("1")})).To(BeTrue())
		Expect(ref("1", true).Equal(resources.Ref{List: v1.ResourceList{v1.ResourceCPU: q("1000m")}, Node: true})).To(BeTrue())
		Expect(ref("1", true).Equal(ref("1", false))).To(BeFalse())
	})
})
