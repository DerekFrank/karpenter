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

package permits_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"sigs.k8s.io/karpenter/pkg/cluster/internal/permits"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

func TestPermits(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Permits")
}

var _ = Describe("Beyond", func() {
	It("should return what's counted with holds less what's counted without, dropping each resource at or below nothing", func() {
		with := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10"), resources.Node: resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi")}
		// A read without holds a moment after one with them can count more of a resource, such as a NodeClaim that
		// launched between the reads.
		without := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), resources.Node: resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("2Gi")}
		Expect(permits.Beyond(with, without)).To(BeComparableTo(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}))
	})
})
