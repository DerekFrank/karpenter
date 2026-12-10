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

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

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
			Eventually(func() int { return state.DerivedOf(s.NodePools.Reader, "np").NodeClaims.Active }).Should(Equal(1))
			replacement := s.Replicas.ReserveReplicas("np", 2, math.MaxInt64)
			Expect(replacement).To(HaveLen(1))
			Expect(s.Replicas.ReserveReplicas("np", 4, math.MaxInt64)).To(HaveLen(2), "reserved past 1 active and 1 held of 4 replicas")
			Expect(s.Replicas.ReserveReplicas("np", 4, math.MaxInt64)).To(BeEmpty())
			Expect(state.DerivedOf(s.NodePools.Reader, "np").CreatedNodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 1}), "counted what's held as created")
			replacement.Release()
			Expect(s.Replicas.ReserveReplicas("np", 4, 3)).To(BeEmpty(), "reserved past the node limit")
			Expect(s.Replicas.ReserveReplicas("np", 4, 4)).To(HaveLen(1))
		})
		It("should name each reservation anew, and hold it until the NodeClaim of its name counts", func() {
			s := newState()
			reservations := s.Replicas.ReserveReplicas("np", 2, math.MaxInt64)
			names := lo.Map(reservations, func(r nodepool.Reservation, _ int) string { return r.NodeClaimName })
			Expect(names).To(HaveEach(MatchRegexp(`^np-[a-z0-9]{5}$`)))
			Expect(lo.Uniq(names)).To(HaveLen(2))
			Expect(state.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 2}))
			apply(limitNodeClaim(names[0], "", false))
			Eventually(func() nodepool.NodeClaimCounts { return state.DerivedOf(s.NodePools.Reader, "np").CreatedNodeClaims }).Should(Equal(nodepool.NodeClaimCounts{Active: 1}))
			Expect(state.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 2}), "counted a NodeClaim and its hold both, or neither")
			reservations.Release()
			Expect(state.DerivedOf(s.NodePools.Reader, "np").NodeClaims).To(Equal(nodepool.NodeClaimCounts{Active: 1}), "a covered hold's Release took its NodeClaim out")
		})
	})

	Context("Resources", func() {
		var s State
		limits := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}
		BeforeEach(func() {
			s = newState()
		})
		held := func() corev1.ResourceList { return nodepool.Held(state.DerivedOf(s.NodePools.Reader, "np")) }
		usage := func() corev1.ResourceList { return state.DerivedOf(s.NodePools.Reader, "np").Usage.Resources }
		statusUsage := func() corev1.ResourceList { return state.DerivedOf(s.NodePools.Reader, "np").StatusUsage }
		usedCPU := func() string { return cpuOf(usage()).String() }

		It("should admit up to the limit, counting usage and what is held", func() {
			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(UsageReservations(s).ReserveResources("c", "np", limits, nodeResources("4"), nil)).ToNot(BeNil())
			Expect(UsageReservations(s).ReserveResources("d", "np", limits, nodeResources("4"), nil)).To(BeNil(), "admitted 2 counted and 12 held against 10")
			Expect(UsageReservations(s).ReserveResources("d", "np", limits, nodeResources("1"), nil)).To(BeNil(), "admitted 2 counted and 9 held against 10")
			Expect(usedCPU()).To(Equal("10"))
			Expect(cpuOf(statusUsage()).String()).To(Equal("2"), "published what's held")
			Expect(cpuOf(held()).String()).To(Equal("8"))
			Expect(held()[resources.Node]).To(BeComparableTo(resource.MustParse("2")))
		})
		It("should hold in a NodeClaim's place until its usage counts its launched capacity", func() {
			Expect(UsageReservations(s).ReserveResources("a", "np", limits, nodeResources("8"), nil)).ToNot(BeNil())

			// Created, not launched: the NodeClaim counts as a node, not its capacity, so what's held counts in its place.
			apply(limitNodeClaim("a", "", false))
			Eventually(statusUsage).Should(HaveKey(resources.Node))
			Expect(cpuOf(statusUsage()).IsZero()).To(BeTrue())
			Expect(usage()).To(BeComparableTo(nodeResources("8")), "counted the NodeClaim and what's held for it both, or neither")
			Expect(cpuOf(held()).String()).To(Equal("8"))

			apply(limitNodeClaim("a", "2", true))
			Eventually(usedCPU).Should(Equal("2"))
			Expect(held()).To(BeEmpty())
		})
		It("should end a hold once its NodeClaim is deleting before it launches", func() {
			Expect(UsageReservations(s).ReserveResources("a", "np", limits, nodeResources("8"), nil)).ToNot(BeNil())
			nc := limitNodeClaim("a", "", false)
			apply(nc)
			markDeleting(nc)
			Eventually(usage).Should(BeEmpty())
			Expect(held()).To(BeEmpty())
		})
		It("should release a hold for a NodeClaim that's never created", func() {
			UsageReservations(s).ReserveResources("a", "np", limits, nodeResources("8"), nil).Release()
			Expect(held()).To(BeEmpty())
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("10"), nil)).ToNot(BeNil())
		})
		It("should credit what the NodeClaims it replaces count, once", func() {
			apply(limitNodeClaim("a", "8", true), limitNodeClaim("other-pool", "8", true))
			Eventually(usedCPU).Should(Equal("8"))
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("8"), nil)).To(BeNil())
			// A NodeClaim of another NodePool, or named twice, isn't credited again.
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("11"), []string{"a", "a", "other-pool"})).To(BeNil())
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("10"), []string{"a", "a", "other-pool"})).ToNot(BeNil())
			// What's held isn't credited, and the credit leaves the NodeClaims' usage as it is.
			Expect(UsageReservations(s).ReserveResources("c", "np", limits, nodeResources("1"), []string{"a"})).To(BeNil())
			Expect(cpuOf(statusUsage()).String()).To(Equal("8"))
			Expect(usedCPU()).To(Equal("18"))
		})
		It("should credit nothing for a replaced NodeClaim that already stopped counting", func() {
			apply(limitNodeClaim("a", "8", true))
			disrupted := limitNodeClaim("a", "8", true)
			disrupted.Status.Conditions = []status.Condition{{Type: v1.ConditionTypeDisruptionReason, Status: metav1.ConditionTrue, Reason: "Drifted", LastTransitionTime: metav1.Now()}}
			apply(disrupted)
			Eventually(usage).Should(BeEmpty())
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("10"), []string{"a"})).ToNot(BeNil())
			Expect(UsageReservations(s).ReserveResources("c", "np", limits, nodeResources("1"), []string{"a"})).To(BeNil(), "credited a NodeClaim that no longer counts")
		})
		It("should expire a hold for a NodeClaim that never counts", func() {
			UsageReservations(s).ReserveResources("a", "np", limits, nodeResources("10"), nil)
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("1"), nil)).To(BeNil())
			env.Clock.Step(nodepool.ReservationTTL)
			Eventually(held).Should(BeEmpty())
			Expect(UsageReservations(s).ReserveResources("b", "np", limits, nodeResources("1"), nil)).ToNot(BeNil())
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
						f := state.DerivedOf(s.NodePools.Reader, "np")
						g.Expect(f.Usage.Resources.Cpu().Value()).To(Equal(counted+holds), "after %s, counted with what's held", step)
						g.Expect(f.StatusUsage.Cpu().Value()).To(Equal(counted), "after %s, counted", step)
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
							var hold *state.Hold
							locked(func() {
								hold = UsageReservations(s).ReserveResources(name, "np", limits, nodeResources("3"), nil)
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
									hold.Release()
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
			// Reservers race without serializing, each creating its NodeClaim launched as soon as it holds, against a
			// recount of Usage: what's counted never exceeds the limit.
			It("should admit atomically under concurrency", func() {
				var mu sync.Mutex
				var violations []string
				apply(test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "np"}}))
				stop := statetest.Notified(s.NodePools.Source(nil), func(r reconcile.Request) {
					if e, _ := s.NodePools.Get(r.Name, client.UnsafeDisableDeepCopy); e.Derived.Usage.Resources.Cpu().Cmp(*limits.Cpu()) > 0 {
						mu.Lock()
						defer mu.Unlock()
						violations = append(violations, fmt.Sprintf("%s counted, over %s", e.Derived.Usage.Resources.Cpu(), limits.Cpu()))
					}
				})
				defer stop()
				var wg sync.WaitGroup
				for w := range 8 {
					wg.Go(func() {
						defer GinkgoRecover()
						for i := range 8 {
							name := fmt.Sprintf("%d-%d", w, i)
							if UsageReservations(s).ReserveResources(name, "np", limits, nodeResources("3"), nil) == nil {
								continue
							}
							apply(limitNodeClaim(name, "2", true))
							remove(limitNodeClaim(name, "", false))
						}
					})
				}
				wg.Wait()
				mu.Lock()
				defer mu.Unlock()
				Expect(violations).To(BeEmpty())
				Eventually(usage).Should(BeEmpty(), "usage after every NodeClaim went away")
				Expect(held()).To(BeEmpty(), "held after every NodeClaim went away")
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
