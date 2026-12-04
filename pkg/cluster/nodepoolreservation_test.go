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
	"fmt"
	"math"
	"math/rand/v2"
	"sync"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("NodePool Reservations", func() {

	Context("Replicas", func() {
		It("should reserve up to replicas less what's active and reserved, within the node limit", func() {
			s := newSuiteState(testContext())
			apply(limitNodeClaim("a", "2", true))
			Eventually(func() int { active, _, _ := s.NodePoolState.GetNodeCount("np"); return active }).Should(Equal(1))
			replacement := s.NodePoolState.ReserveNodeCount("np", math.MaxInt64, 1)
			Expect(s.NodePoolState.ReserveReplicas("np", 4, math.MaxInt64)).To(HaveLen(2), "reserved past 1 active and 1 reserved of 4 replicas")
			Expect(s.NodePoolState.ReserveReplicas("np", 4, math.MaxInt64)).To(BeEmpty())
			replacement.Release()
			Expect(s.NodePoolState.ReserveReplicas("np", 4, 3)).To(BeEmpty(), "reserved past the node limit")
			Expect(s.NodePoolState.ReserveReplicas("np", 4, 4)).To(HaveLen(1))
		})
	})

	Context("Resources", func() {
		var s State
		limits := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}
		BeforeEach(func() {
			s = newSuiteState(testContext())
		})
		reserved := func() corev1.ResourceList { return s.NodePoolState.Fields("np").ReservedResources }
		usage := func() corev1.ResourceList { return s.NodePoolState.Fields("np").Usage }
		usedCPU := func() string { return cpuOf(usage()).String() }

		It("should admit up to the limit, counting usage and what is held", func() {
			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("4"), nil)).To(BeNil(), "admitted 2 counted and 12 held against 10")
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("1"), nil)).To(BeNil(), "admitted 2 counted and 9 held against 10")
			Expect(cpuOf(reserved()).String()).To(Equal("8"))
			Expect(reserved()[resources.Node]).To(BeComparableTo(resource.MustParse("2")))
		})
		It("should hold a bound reservation until its NodeClaim's usage counts its launched capacity", func() {
			reservation := s.NodePoolState.ReserveResources("np", limits, nodeResources("8"), nil)
			Expect(reservation).ToNot(BeNil())
			reservation.Bind("a")

			// Created, not launched: Usage counts the NodeClaim as a node, not its capacity, so the reservation holds.
			apply(limitNodeClaim("a", "", false))
			Eventually(func() corev1.ResourceList { return usage() }).Should(HaveKey(resources.Node))
			Expect(cpuOf(usage()).IsZero()).To(BeTrue())
			Expect(cpuOf(reserved()).String()).To(Equal("8"))

			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Eventually(reserved).Should(BeEmpty())
		})
		It("should release a bound reservation once its NodeClaim is deleting before it launches", func() {
			reservation := s.NodePoolState.ReserveResources("np", limits, nodeResources("8"), nil)
			reservation.Bind("a")
			nc := limitNodeClaim("a", "", false)
			apply(nc)
			markDeleting(nc)
			Eventually(reserved).Should(BeEmpty())
		})
		It("should release a reservation for a NodeClaim that's never created", func() {
			s.NodePoolState.ReserveResources("np", limits, nodeResources("8"), nil).Release()
			Expect(reserved()).To(BeEmpty())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("10"), nil)).ToNot(BeNil())
		})
		It("should credit what the NodeClaims it replaces count, once", func() {
			apply(limitNodeClaim("a", "8", true), limitNodeClaim("other-pool", "8", true))
			Eventually(usedCPU).Should(Equal("8"))
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("8"), nil)).To(BeNil())
			// A NodeClaim of another NodePool, or named twice, isn't credited again.
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("11"), []string{"a", "a", "other-pool"})).To(BeNil())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("10"), []string{"a", "a", "other-pool"})).ToNot(BeNil())
			// What's held isn't credited, and the credit leaves Usage as it is.
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("1"), []string{"a"})).To(BeNil())
			Expect(cpuOf(usage()).String()).To(Equal("8"))
		})
		It("should credit nothing for a replaced NodeClaim that already stopped counting", func() {
			apply(limitNodeClaim("a", "8", true))
			disrupted := limitNodeClaim("a", "8", true)
			disrupted.Status.Conditions = []status.Condition{{Type: v1.ConditionTypeDisruptionReason, Status: metav1.ConditionTrue, Reason: "Drifted", LastTransitionTime: metav1.Now()}}
			apply(disrupted)
			Eventually(usage).Should(BeEmpty())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("10"), []string{"a"})).ToNot(BeNil())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("1"), []string{"a"})).To(BeNil(), "credited a NodeClaim that no longer counts")
		})
		It("should expire a reservation that's never counted", func() {
			s.NodePoolState.ReserveResources("np", limits, nodeResources("10"), nil)
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("1"), nil)).To(BeNil())
			env.Clock.Step(ReservationTTL)
			Eventually(reserved).Should(BeEmpty())
			Expect(s.NodePoolState.ReserveResources("np", limits, nodeResources("1"), nil)).ToNot(BeNil())
		})
		// The reservers race through env.Client.
		Context("Concurrent reservers", func() {
			// Reservers that create, launch and delete NodeClaims of random sizes race against the limit, and after each step
			// the fields settle on a recount of the NodeClaims and the live reservations: each NodeClaim counts at least
			// once, in Usage or held, and what's counted and held never exceeds the limit. A step and its check hold mu, so
			// each check reads the stores once the step's write has settled.
			It("should never exceed the limit or count a NodeClaim zero times", func() {
				var mu sync.Mutex // serializes a step with its check
				held, launched := map[string]int64{}, map[string]int64{}
				var violations []string
				// g records a failed check as a violation, since a Gomega failure inside a goroutine holding mu can hang the spec.
				g := NewGomega(func(message string, _ ...int) { violations = append(violations, message) })
				check := func(step string) {
					var counted, holding int64
					for _, cpu := range launched {
						counted += cpu
					}
					for _, cpu := range held {
						holding += cpu
					}
					g.Expect(counted+holding).To(BeNumerically("<=", limits.Cpu().Value()), "after %s, counted and held over the limit", step)
					g.Eventually(func(g Gomega) {
						f := s.NodePoolState.Fields("np")
						g.Expect(f.Usage.Cpu().Value()).To(Equal(counted), "after %s, counted", step)
						g.Expect(f.ReservedResources.Cpu().Value()).To(Equal(holding), "after %s, held", step)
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
							var reservation ResourceReservation
							locked(func() {
								reservation = s.NodePoolState.ReserveResources("np", limits, nodeResources("3"), nil)
								if reservation != nil {
									held[name] = 3
								}
								check("reserve " + name)
							})
							if reservation == nil {
								continue
							}
							released := false
							locked(func() {
								if r.IntN(5) == 0 {
									reservation.Release()
									delete(held, name)
									check("release " + name)
									released = true
									return
								}
								reservation.Bind(name)
								apply(limitNodeClaim(name, "", false))
								check("create " + name)
							})
							if released {
								continue
							}
							locked(func() {
								cpu := int64(1 + r.IntN(3))
								apply(limitNodeClaim(name, fmt.Sprint(cpu), true))
								delete(held, name)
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
			// Reservers race without serializing, each counting its NodeClaim's launched capacity before binding its
			// reservation, as a create through the overlay can, against a recount of Usage: what NodeClaims count never
			// exceeds the limit.
			It("should admit atomically under concurrency", func() {
				var mu sync.Mutex
				var violations []string
				apply(test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "np"}}))
				stop := s.NodePoolState.store.Subscribe(func(c state.Change[string, *v1.NodePool, NodePoolFields, NodePoolIntent]) {
					if c.New.Derived.Usage.Cpu().Cmp(*limits.Cpu()) > 0 {
						mu.Lock()
						defer mu.Unlock()
						violations = append(violations, fmt.Sprintf("%s counted, over %s", c.New.Derived.Usage.Cpu(), limits.Cpu()))
					}
				})
				defer stop()
				var wg sync.WaitGroup
				for w := range 8 {
					wg.Go(func() {
						defer GinkgoRecover()
						for i := range 8 {
							name := fmt.Sprintf("%d-%d", w, i)
							reservation := s.NodePoolState.ReserveResources("np", limits, nodeResources("3"), nil)
							if reservation == nil {
								continue
							}
							apply(limitNodeClaim(name, "2", true))
							reservation.Bind(name)
							remove(limitNodeClaim(name, "", false))
						}
					})
				}
				wg.Wait()
				mu.Lock()
				defer mu.Unlock()
				Expect(violations).To(BeEmpty())
				Eventually(usage).Should(BeEmpty(), "usage after every NodeClaim went away")
				Eventually(reserved).Should(BeEmpty(), "held after every NodeClaim went away")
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
