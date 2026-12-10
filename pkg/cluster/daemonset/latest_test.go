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
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

func TestDaemonSet(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "DaemonSet")
}

var _ = ginkgo.Describe("Latest", func() {
	base := time.Unix(1_700_000_000, 0)
	pod := func(name string, age time.Duration, cpu string) latestContribution {
		return latestContribution{
			pod:       types.NamespacedName{Namespace: "default", Name: name},
			createdAt: base.Add(age),
			requests:  corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
		}
	}
	var zero latestContribution
	expectSample := func(l Latest, want latestContribution, n int) {
		ginkgo.GinkgoHelper()
		Expect(l.N).To(Equal(n))
		Expect(l.Pod).To(Equal(want.pod))
		Expect(l.CreatedAt).To(Equal(want.createdAt))
		Expect(resources.Resources(l.Requests).Equal(resources.Resources(want.requests))).To(BeTrue(), "requests %v, want %v", l.Requests, want.requests)
	}

	// Latest depends on history, so it's checked by its own laws, in place of the recount law ExpectContribution checks.
	ginkgo.It("should keep its laws: N counts the current pods, a newer pod replaces the sample, an older pod's change or deletion leaves it, and none clears it", func() {
		var l Latest
		Expect(zero.Update(l, zero)).To(Equal(Latest{}), "zero onto zero is no change")

		old, next := pod("a", 0, "1"), pod("b", time.Second, "2")
		l = old.Update(l, zero)
		expectSample(l, old, 1)
		l = next.Update(l, zero)
		expectSample(l, next, 2)
		Expect(zero.Update(l, zero)).To(Equal(l), "zero onto zero is no change")

		// An older pod's change leaves the sample, however its requests change.
		l = pod("a", 0, "3").Update(l, old)
		expectSample(l, next, 2)
		// The sampled pod's own change replaces it.
		resized := pod("b", time.Second, "4")
		l = resized.Update(l, next)
		expectSample(l, resized, 2)
		// The sampled pod's deletion keeps it, until a newer pod arrives.
		l = zero.Update(l, resized)
		expectSample(l, resized, 1)
		newest := pod("c", 2*time.Second, "5")
		l = newest.Update(l, zero)
		expectSample(l, newest, 2)
		// An older pod's arrival leaves the sample; at the same creation time, the greater key is newer.
		l = pod("0", 0, "6").Update(l, zero)
		expectSample(l, newest, 3)
		tie := pod("d", 2*time.Second, "7")
		l = tie.Update(l, zero)
		expectSample(l, tie, 4)
		// With no pods, it clears.
		l = zero.Update(zero.Update(zero.Update(zero.Update(l, tie), pod("0", 0, "6")), newest), pod("a", 0, "3"))
		Expect(l).To(Equal(Latest{}))
	})
	ginkgo.It("should count the current pods and sample the newest pod added since it last had none, over random changes", func() {
		r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a seeded generator of test cases
		for range 50 {
			var l Latest
			current := map[string]latestContribution{}
			var newest latestContribution
			for range 200 {
				name := fmt.Sprintf("p%d", r.IntN(8))
				prev := current[name]
				switch {
				case r.IntN(3) == 0:
					delete(current, name)
					l = zero.Update(l, prev)
				case prev.Covers(latestContribution{}):
					// A change of the pod's requests, at its creation time.
					next := pod(name, prev.createdAt.Sub(base), fmt.Sprint(r.IntN(9)+1))
					current[name] = next
					l = next.Update(l, prev)
					if next.pod == newest.pod && next.createdAt.Equal(newest.createdAt) {
						newest = next
					}
				default:
					next := pod(name, time.Duration(r.IntN(20))*time.Second, fmt.Sprint(r.IntN(9)+1))
					current[name] = next
					l = next.Update(l, zero)
					if !newest.Covers(latestContribution{}) || newerThan(next, Latest{Pod: newest.pod, CreatedAt: newest.createdAt}) {
						newest = next
					}
				}
				if len(current) == 0 {
					newest = zero
					Expect(l).To(Equal(Latest{}))
					continue
				}
				expectSample(l, newest, len(current))
			}
		}
	})
	ginkgo.It("should replace the sample in O(1), sharing the requests rather than copying them", func() {
		p := pod("a", 0, "1")
		l := p.Update(Latest{}, zero)
		l.Requests[corev1.ResourceMemory] = resource.MustParse("1Gi")
		Expect(p.requests).To(HaveKey(corev1.ResourceMemory), "the sample shares the pod's requests")
	})
	ginkgo.It("should keep the contribution laws from no pods, where history leaves nothing behind", func() {
		// From a Latest of no pods, adding a pod and taking it out leaves none, and a newer pod in place of an older one
		// samples the newer one either way. From any other Latest, the sample depends on history, which the spec above
		// checks.
		equal := func(a, b Latest) bool {
			return a.Pod == b.Pod && a.CreatedAt.Equal(b.CreatedAt) && a.N == b.N && resources.Resources(a.Requests).Equal(resources.Resources(b.Requests))
		}
		statetest.ExpectContributionWith[Latest, latestContribution](ginkgo.GinkgoT(), equal, Latest{}, pod("a", 0, "1"), pod("b", time.Second, "2"))
		statetest.ExpectContributionWith[Latest, latestContribution](ginkgo.GinkgoT(), equal, Latest{}, pod("a", 0, "1"), pod("a", 0, "3"))
	})
	ginkgo.It("should compare a pod's contributions by key, creation time and requests", func() {
		Expect(pod("a", 0, "1").Equal(pod("a", 0, "1"))).To(BeTrue())
		Expect(pod("a", 0, "1").Equal(pod("a", 0, "2"))).To(BeFalse())
		Expect(pod("a", 0, "1").Equal(pod("b", 0, "1"))).To(BeFalse())
		Expect(pod("a", 0, "1").Equal(pod("a", time.Second, "1"))).To(BeFalse())
	})
})

// newerThan returns whether c's pod is at least as new as l's sample, by creation time and then key: the order the
// generated Update samples by, written out as the oracle the random walk checks it against.
func newerThan(c latestContribution, l Latest) bool {
	if !c.createdAt.Equal(l.CreatedAt) {
		return c.createdAt.After(l.CreatedAt)
	}
	if c.pod.Namespace != l.Pod.Namespace {
		return c.pod.Namespace > l.Pod.Namespace
	}
	return c.pod.Name >= l.Pod.Name
}
