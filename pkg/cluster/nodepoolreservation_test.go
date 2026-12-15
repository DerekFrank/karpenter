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

package cluster

import (
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/lifecycle"

	"fmt"
	"math"
	"math/rand/v2"
	"sync"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("NodePool Reservations", func() {
	// newState builds cluster state holding the NodePool np, which the specs reserve against.
	newState := func() State {
		GinkgoHelper()
		s := newSuiteState(testContext())
		apply(test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "np"}}))
		return s
	}
	Context("Replicas", func() {
		It("should reserve up to replicas less what's active, held among it, within the node limit", func() {
			s := newState()
			apply(limitNodeClaim("a", "2", true))
			Eventually(func() int { return statetest.DerivedOf(s.NodePools.Reader, "np").NodeClaims.Active }).Should(Equal(1))
			replacement := s.Replicas.RequestPermits("np", 2, math.MaxInt64)
			Expect(replacement).To(HaveLen(1))
			Expect(s.Replicas.RequestPermits("np", 4, math.MaxInt64)).To(HaveLen(2), "reserved past 1 active and 1 held of 4 replicas")
			Expect(s.Replicas.RequestPermits("np", 4, math.MaxInt64)).To(BeEmpty())
			Expect(withoutPermitsNodePool(s).NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 1}), "counted what's permitted as created")
			replacement.Surrender()
			Expect(s.Replicas.RequestPermits("np", 4, 3)).To(BeEmpty(), "reserved past the node limit")
			Expect(s.Replicas.RequestPermits("np", 4, 4)).To(HaveLen(1))
		})
		It("should name each reservation anew, and hold it until the NodeClaim of its name counts", func() {
			s := newState()
			reservations := s.Replicas.RequestPermits("np", 2, math.MaxInt64)
			names := lo.Map(reservations, func(r nodepool.ReplicaPermit, _ int) string { return r.NodeClaimName })
			Expect(names).To(HaveEach(MatchRegexp(`^np-[a-z0-9]{5}$`)))
			Expect(lo.Uniq(names)).To(HaveLen(2))
			Expect(statetest.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 2}))
			apply(limitNodeClaim(names[0], "", false))
			Eventually(func() nodepool.NodeClaimCounts {
				return withoutPermitsNodePool(s).NodeClaims
			}).Should(Equal(nodepool.NodeClaimCounts{Active: 1}))
			Expect(statetest.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 2}), "counted a NodeClaim and its permit both, or neither")
			reservations.Surrender()
			Expect(statetest.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 1}), "a replaced permit's Surrender took its NodeClaim out")
		})
	})

	Context("Resources", func() {
		var s State
		limits := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}
		BeforeEach(func() {
			s = newState()
		})
		held := func() corev1.ResourceList { return nodepool.Permitted(s.NodePools.Reader, "np") }
		usage := func() corev1.ResourceList { return statetest.DerivedOf(s.NodePools.Reader, "np").Usage.Resources }
		// statusUsage is what the NodePool's status.resources publish: what its NodeClaims count by their status.capacity.
		statusUsage := func() corev1.ResourceList { return statetest.DerivedOf(s.NodePools.Reader, "np").Resources.Resources }
		usedCPU := func() string { return cpuOf(usage()).String() }

		It("should admit up to the limit, counting usage and what is permitted", func() {
			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(Usage(s).RequestPermit("c", "np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(Usage(s).RequestPermit("d", "np", limits, nodeResources("4"), nil)).To(BeNil(), "admitted 2 counted and 12 permitted against 10")
			Expect(Usage(s).RequestPermit("d", "np", limits, nodeResources("1"), nil)).To(BeNil(), "admitted 2 counted and 9 permitted against 10")
			Expect(usedCPU()).To(Equal("10"))
			Expect(cpuOf(statusUsage()).String()).To(Equal("2"), "published what's permitted")
			Expect(cpuOf(held()).String()).To(Equal("8"))
			Expect(held()[resources.Node]).To(BeComparableTo(resource.MustParse("2")))
		})
		It("should hold in a NodeClaim's place until its usage counts its launched capacity", func() {
			Expect(Usage(s).RequestPermit("a", "np", limits, nodeResources("8"), nil)).ToNot(BeNil())

			// Created, not launched: the NodeClaim counts nothing against the limit, so what's permitted counts in its
			// place, and its status counts it as a node, not its capacity.
			apply(limitNodeClaim("a", "", false))
			Eventually(statusUsage).Should(HaveKey(resources.Node))
			Expect(cpuOf(statusUsage()).IsZero()).To(BeTrue())
			Expect(usage()).To(BeComparableTo(nodeResources("8")), "counted the NodeClaim and what's permitted for it both, or neither")
			Expect(cpuOf(held()).String()).To(Equal("8"))
			Expect(held()).ToNot(HaveKey(resources.Node), "held the node its status counts")

			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Expect(held()).To(BeEmpty())
		})
		It("should keep a permit whose NodeClaim is deleting before it launches until the NodeClaim goes", func() {
			Expect(Usage(s).RequestPermit("a", "np", limits, nodeResources("8"), nil)).ToNot(BeNil())
			nc := limitNodeClaim("a", "", false)
			apply(nc)
			markDeleting(nc)
			Eventually(statusUsage).Should(BeEmpty())
			Expect(usage()).To(BeComparableTo(nodeResources("8")), "ended the permit of a NodeClaim that's deleting")
			Expect(held()).To(BeComparableTo(nodeResources("8")))
			remove(nc)
			Eventually(usage).Should(BeEmpty())
			Expect(held()).To(BeEmpty())
		})
		It("should keep a permit whose NodeClaim is deleting before it launches until its Until", func() {
			Expect(Usage(s).RequestPermit("a", "np", limits, nodeResources("8"), nil)).ToNot(BeNil())
			nc := limitNodeClaim("a", "", false)
			apply(nc)
			markDeleting(nc)
			Eventually(statusUsage).Should(BeEmpty())
			env.Clock.Step(lifecycle.LaunchTimeout - 1)
			Expect(usage()).To(BeComparableTo(nodeResources("8")), "ended the permit before its Until")
			env.Clock.Step(1)
			Expect(usage()).To(BeEmpty())
			Expect(held()).To(BeEmpty())
		})
		It("should surrender a permit for a NodeClaim that's never created", func() {
			Usage(s).RequestPermit("a", "np", limits, nodeResources("8"), nil).Surrender()
			Expect(held()).To(BeEmpty())
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("10"), nil)).ToNot(BeNil())
		})
		It("should credit what the NodeClaims it replaces count, once", func() {
			apply(limitNodeClaim("a", "8", true), limitNodeClaim("other-pool", "8", true))
			Eventually(usedCPU).Should(Equal("8"))
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("8"), nil)).To(BeNil())
			// A NodeClaim of another NodePool, or named twice, isn't credited again.
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("11"), []string{"a", "a", "other-pool"})).To(BeNil())
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("10"), []string{"a", "a", "other-pool"})).ToNot(BeNil())
			// What's held isn't credited, and the credit leaves the NodeClaims' usage as it is.
			Expect(Usage(s).RequestPermit("c", "np", limits, nodeResources("1"), []string{"a"})).To(BeNil())
			Expect(cpuOf(statusUsage()).String()).To(Equal("8"))
			Expect(usedCPU()).To(Equal("18"))
		})
		It("should credit nothing for a replaced NodeClaim that already stopped counting", func() {
			apply(limitNodeClaim("a", "8", true))
			disrupted := limitNodeClaim("a", "8", true)
			disrupted.Status.Conditions = []status.Condition{{Type: v1.ConditionTypeDisruptionReason, Status: metav1.ConditionTrue, Reason: "Drifted", LastTransitionTime: metav1.Now()}}
			apply(disrupted)
			Eventually(usage).Should(BeEmpty())
			Expect(Usage(s).RequestPermit("b", "np", limits, nodeResources("10"), []string{"a"})).ToNot(BeNil())
			Expect(Usage(s).RequestPermit("c", "np", limits, nodeResources("1"), []string{"a"})).To(BeNil(), "credited a NodeClaim that no longer counts")
		})
		// The reservers race through env.Client.
		Context("Concurrent reservers", func() {
			// Reservers that create, launch and delete NodeClaims of random sizes race against the limit, and after each step
			// the fields settle on a recount of the NodeClaims and the live holds: each NodeClaim counts exactly once, by
			// itself or held, and what's counted never exceeds the limit. A step and its check hold mu, so each check reads
			// the stores once the step's write has settled.
			It("should never exceed the limit or count a NodeClaim zero times or twice", func() {
				var mu sync.Mutex // serializes a step with its check
				holding, launched := map[string]int64{}, map[string]int64{}
				var violations []string
				// g records a failed check as a violation, since a Gomega failure inside a goroutine holding mu can hang the spec.
				g := NewGomega(func(message string, _ ...int) { violations = append(violations, message) })
				check := func(step string) {
					var counted, holds int64
					for _, cpu := range launched {
						counted += cpu
					}
					for _, cpu := range holding {
						holds += cpu
					}
					g.Expect(counted+holds).To(BeNumerically("<=", limits.Cpu().Value()), "after %s, counted and held over the limit", step)
					g.Eventually(func(g Gomega) {
						f := statetest.DerivedOf(s.NodePools.Reader, "np")
						g.Expect(f.Usage.Resources.Cpu().Value()).To(Equal(counted+holds), "after %s, counted with what's permitted", step)
						g.Expect(cpuOf(withoutPermitsNodePool(s).Usage.Resources).Value()).To(Equal(counted), "after %s, counted", step)
					}).Should(Succeed())
				}
				var wg sync.WaitGroup
				for w := range 8 {
					wg.Go(func() {
						defer GinkgoRecover()
						r := rand.New(rand.NewPCG(uint64(w), 0)) //nolint:gosec // a seeded source makes failures reproducible
						// locked runs a step and its check holding mu, and releases it if the step fails.
						locked := func(step func()) {
							mu.Lock()
							defer mu.Unlock()
							step()
						}
						for i := range 8 {
							name := fmt.Sprintf("%d-%d", w, i)
							var hold *state.Permit
							locked(func() {
								hold = Usage(s).RequestPermit(name, "np", limits, nodeResources("3"), nil)
								if hold != nil {
									holding[name] = 3
								}
								check("reserve " + name)
							})
							if hold == nil {
								continue
							}
							released := false
							locked(func() {
								if r.IntN(5) == 0 {
									hold.Surrender()
									delete(holding, name)
									check("release " + name)
									released = true
									return
								}
								apply(limitNodeClaim(name, "", false))
								check("create " + name)
							})
							if released {
								continue
							}
							locked(func() {
								cpu := int64(1 + r.IntN(3))
								apply(limitNodeClaim(name, fmt.Sprint(cpu), true))
								delete(holding, name)
								launched[name] = cpu
								check("launch " + name)
							})
							locked(func() {
								remove(limitNodeClaim(name, "", false))
								delete(launched, name)
								check("delete " + name)
							})
						}
					})
				}
				wg.Wait()
				Expect(violations).To(BeEmpty())
			})
		})
	})
})

// limitNodeClaim is a NodeClaim of NodePool np, or of another NodePool for the name "other-pool", launched with cpu
// CPU if launched.
func limitNodeClaim(name, cpu string, launched bool) *v1.NodeClaim {
	pool := "np"
	if name == "other-pool" {
		pool = "other"
	}
	nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1.NodePoolLabelKey: pool}}})
	nc.Status.ProviderID = ""
	if launched {
		nc.Status.ProviderID = "fake://" + name
		nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}
	}
	return nc
}

func cpuOf(l corev1.ResourceList) *resource.Quantity { return l.Cpu() }

// withoutPermitsNodePool returns the fields of the NodePool np, which every spec here counts against, read without what's permitted.
func withoutPermitsNodePool(s State) nodepool.Derived {
	e, _ := s.NodePools.Get("np", state.WithoutPermits())
	return e.Derived
}
