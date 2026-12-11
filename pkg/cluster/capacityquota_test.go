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
	"context"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("CapacityQuota", func() {
	It("should count a NodeClaim's launched capacity once its usage holds more than its one node", func() {
		Expect(capacityCounted(quotaUsage(nil))).To(BeFalse(), "an unlaunched NodeClaim's one node")
		Expect(capacityCounted(quotaUsage(nodeResources("2")))).To(BeTrue(), "a launched NodeClaim's capacity")
		Expect(capacityCounted(resources.Resources{corev1.ResourceCPU: resource.MustParse("1")})).To(BeTrue(), "capacity without the node")
	})

	var s State
	BeforeEach(func() {
		s = newSuiteState(testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
	})
	quotas := func() *CapacityQuotas { return s.CapacityQuotas }
	// enforce reconciles the quota controller for the CapacityQuota named name, as its source enqueues it on the
	// CapacityQuota store's change.
	enforce := func(name string) {
		GinkgoHelper()
		_, err := NewQuotaController(quotas()).Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		Expect(err).ToNot(HaveOccurred())
	}
	// putQuota applies the CapacityQuota and enforces it.
	putQuota := func(q *autoscalingv1beta1.CapacityQuota) {
		GinkgoHelper()
		apply(q)
		enforce(q.Name)
	}
	removeQuota := func(name string) {
		GinkgoHelper()
		remove(&autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: name}})
		enforce(name)
	}
	used := func(name string) corev1.ResourceList { return derivedOf(quotas().Reader, name).Used }
	reserved := func(name string) corev1.ResourceList { return derivedOf(quotas().Reader, name).Reserved }
	// teamA is a NodeClaim of team a that hasn't launched.
	teamA := []scheduling.Requirements{scheduling.NewLabelRequirements(map[string]string{"team": "a"})}

	It("should count launched NodeClaims against the quotas that select them", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("b", team("b"), "8"))
		apply(quotaNodeClaim("nc", "a", "4"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("4"))
		Eventually(func() corev1.ResourceList { return used("b") }).Should(BeEmpty())
	})
	It("should count a NodeClaim that hasn't launched as a node against every quota it may match", func() {
		putQuota(capacityQuota("zone-1", &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}}, "8"))
		putQuota(capacityQuota("b", team("b"), "8"))
		// The zone is open, so it may launch in test-zone-1; it has no team label, so it won't be team b's.
		apply(quotaNodeClaim("nc", "", ""))
		Eventually(func() corev1.ResourceList { return used("zone-1") }).Should(HaveLen(1))
		Eventually(func() resource.Quantity { return used("zone-1")[resources.Node] }).Should(BeComparableTo(resource.MustParse("1")))
		Eventually(func() corev1.ResourceList { return used("b") }).Should(BeEmpty())
	})
	It("should stop counting a NodeClaim once it's disrupted", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		apply(quotaNodeClaim("nc", "a", "4"))
		disrupted := quotaNodeClaim("nc", "a", "4")
		disrupted.Status.Conditions = []status.Condition{{Type: v1.ConditionTypeDisruptionReason, Status: metav1.ConditionTrue, Reason: "Drifted", LastTransitionTime: metav1.Now()}}
		apply(disrupted)
		Eventually(func() corev1.ResourceList { return used("a") }).Should(BeEmpty())
	})
	It("should count Nodes Karpenter doesn't manage", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		node := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"team": "a"}}, Capacity: cpu("6")})
		apply(node)
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("6"))
		managed := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"team": "a", v1.NodePoolLabelKey: "np"}}, Capacity: cpu("6")})
		apply(managed)
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("6"), "counted a Node Karpenter manages")

		remove(node)
		Eventually(func() corev1.ResourceList { return used("a") }).Should(BeEmpty())
	})
	It("should count a Node its NodeClaim owns through the NodeClaim alone, before the Node has its NodePool label", func() {
		putQuota(capacityQuota("a", team("a"), "16"))
		nodeClaim := quotaNodeClaim("nc", "a", "4")
		apply(nodeClaim)
		node := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{
			Labels:          map[string]string{"team": "a"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "karpenter.sh/v1", Kind: "NodeClaim", Name: nodeClaim.Name, UID: nodeClaim.UID}},
		}, Capacity: cpu("4")})
		apply(node)
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("4"), "counted the Node and its NodeClaim")
		Eventually(func() resource.Quantity { return used("a")[resources.Node] }).Should(BeComparableTo(resource.MustParse("1")))
	})
	It("should count what exists against a quota added after it, and recount once its selector changes", func() {
		apply(quotaNodeClaim("nc-a", "a", "4"))
		apply(quotaNodeClaim("nc-b", "b", "2"))
		putQuota(capacityQuota("q", team("a"), "8"))
		Eventually(func() string { return cpuOf(used("q")).String() }).Should(Equal("4"))
		Expect(quotas().Synced()).To(BeTrue())

		putQuota(capacityQuota("q", team("b"), "8"))
		Eventually(func() string { return cpuOf(used("q")).String() }).Should(Equal("2"))

		removeQuota("q")
		Expect(quotas().Quotas()).To(BeEmpty())
		Eventually(func() corev1.ResourceList { return used("q") }).Should(BeEmpty())
	})
	It("should enforce a quota from its controller, not on the CapacityQuota store's notification, and be synced once it has", func() {
		apply(quotaNodeClaim("nc", "a", "4"))
		// The informer feeds the CapacityQuota store; nothing rebuilds on the goroutine that changes it.
		apply(capacityQuota("q", team("a"), "8"))
		Expect(quotas().Quotas()).To(BeEmpty(), "enforced on the store's notification")
		Expect(quotas().Synced()).To(BeFalse(), "synced before the quota is enforced")

		enforce("q")
		Expect(quotas().Quotas()).To(HaveLen(1))
		e, _ := quotas().quotas.Get("q")
		Expect(e.Intent.Enforced.Value.quota).To(Equal(quotas().Quotas()[0]), "the enforced quota is the CapacityQuota's intent")
		Eventually(func() string { return cpuOf(used("q")).String() }).Should(Equal("4"))
		Expect(quotas().Synced()).To(BeTrue())

		remove(&autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: "q"}})
		Expect(quotas().Synced()).To(BeFalse(), "synced while a deleted quota is enforced")
		enforce("q")
		Expect(quotas().Quotas()).To(BeEmpty())
		Eventually(func() corev1.ResourceList { return used("q") }).Should(BeEmpty())
		Expect(quotas().Synced()).To(BeTrue())
	})
	It("should not enforce a quota with an invalid selector", func() {
		invalid := capacityQuota("q", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "team", Operator: "Bogus"}}}, "0")
		putQuota(invalid)
		Expect(quotas().Quotas()).To(BeEmpty())
		Expect(quotas().Synced()).To(BeTrue())
		reservations, refused := quotas().Reserve(teamA, nodeResources("1"), nil)
		Expect(refused).To(BeEmpty())
		Expect(reservations).To(BeEmpty())
	})
	It("should reserve against every quota a NodeClaim may match, in name order, and hold none when one refuses", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("all", nil, "10"))
		apply(quotaNodeClaim("nc", "b", "6"))
		Eventually(func() string { return cpuOf(used("all")).String() }).Should(Equal("6"))

		// Fits team a's quota, but not the cluster-wide one, so it holds against neither.
		reservations, refused := quotas().Reserve(teamA, nodeResources("6"), nil)
		Expect(refused).To(Equal("all"))
		Expect(reservations).To(BeEmpty())
		Expect(reserved("a")).To(BeEmpty())

		reservations, refused = quotas().Reserve(teamA, nodeResources("4"), nil)
		Expect(refused).To(BeEmpty())
		Expect(reservations).To(HaveLen(2))
		Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("4"))
		Eventually(func() string { return cpuOf(reserved("all")).String() }).Should(Equal("4"))
		reservations.Release()
		Expect(reserved("a")).To(BeEmpty())
		Expect(reserved("all")).To(BeEmpty())
	})
	It("should hold a bound reservation until its NodeClaim's launched capacity counts", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		reservations, _ := quotas().Reserve(teamA, nodeResources("8"), nil)
		Expect(reservations).To(HaveLen(1))
		reservations[0].Bind("nc")
		apply(quotaNodeClaim("nc", "a", ""))
		Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("8"))

		apply(quotaNodeClaim("nc", "a", "2"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("2"))
		Eventually(func() corev1.ResourceList { return reserved("a") }).Should(BeEmpty())
	})
	It("should release a bound reservation once its NodeClaim launches where the quota doesn't select it", func() {
		putQuota(capacityQuota("zone-1", &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}}, "8"))
		reservations, _ := quotas().Reserve([]scheduling.Requirements{scheduling.NewRequirements()}, nodeResources("8"), nil)
		Expect(reservations).To(HaveLen(1))
		reservations[0].Bind("nc")
		apply(quotaNodeClaim("nc", "", ""))
		launched := quotaNodeClaim("nc", "", "2")
		launched.Labels[corev1.LabelTopologyZone] = "test-zone-2"
		apply(launched)
		Eventually(func() corev1.ResourceList { return used("zone-1") }).Should(BeEmpty())
		Eventually(func() corev1.ResourceList { return reserved("zone-1") }).Should(BeEmpty())
	})
	It("should credit the NodeClaims a replacement replaces", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		apply(quotaNodeClaim("candidate", "a", "8"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("8"))
		_, refused := quotas().Reserve(teamA, nodeResources("8"), nil)
		Expect(refused).To(Equal("a"))
		reservations, refused := quotas().Reserve(teamA, nodeResources("8"), []string{"candidate"})
		Expect(refused).To(BeEmpty())
		Expect(reservations).To(HaveLen(1))
	})
	It("should release the reservations against a quota whose spec changes, and admit against the new spec", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		reservations, _ := quotas().Reserve(teamA, nodeResources("8"), nil)
		Expect(reservations).To(HaveLen(1))
		putQuota(capacityQuota("a", team("a"), "16"))
		Eventually(func() corev1.ResourceList { return reserved("a") }).Should(BeEmpty())
		reservations, refused := quotas().Reserve(teamA, nodeResources("16"), nil)
		Expect(refused).To(BeEmpty())
		Expect(reservations).To(HaveLen(1))
	})
	// The reservers race through env.Client.
	Context("Concurrent reservers", func() {
		// Reservers that create, launch and delete NodeClaims of random teams and sizes race against two overlapping quotas,
		// and after each step every quota's fields settle on a recount of the NodeClaims and the live reservations: each
		// NodeClaim counts at least once, in Used or held, and what's counted and held never exceeds a quota's limit. A
		// step and its check hold mu, so each check reads the stores once the step's write has settled.
		It("should never exceed a quota or count a NodeClaim zero times", func() {
			putQuota(capacityQuota("a", team("a"), "12"))
			putQuota(capacityQuota("all", nil, "20"))
			limits := map[string]int64{"a": 12, "all": 20}
			var mu sync.Mutex // serializes a step with its check
			type live struct {
				team string
				cpu  int64
			}
			held, launched := map[string]live{}, map[string]live{}
			var violations []string
			// g records a failed check as a violation, since a Gomega failure inside a goroutine holding mu can hang the spec.
			g := NewGomega(func(message string, _ ...int) { violations = append(violations, message) })
			check := func(step string) {
				for name, limit := range limits {
					var counted, holding int64
					for _, l := range launched {
						if name == "all" || l.team == name {
							counted += l.cpu
						}
					}
					for _, l := range held {
						if name == "all" || l.team == name {
							holding += l.cpu
						}
					}
					g.Expect(counted+holding).To(BeNumerically("<=", limit), "after %s, quota %s counted and held over its limit", step, name)
					g.Eventually(func(g Gomega) {
						f := derivedOf(quotas().Reader, name)
						g.Expect(f.Used.Cpu().Value()).To(Equal(counted), "after %s, quota %s counted", step, name)
						g.Expect(f.Reserved.Cpu().Value()).To(Equal(holding), "after %s, quota %s held", step, name)
					}).Should(Succeed())
				}
			}
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Go(func() {
					defer GinkgoRecover()
					r := rand.New(rand.NewPCG(uint64(w), 1)) //nolint:gosec // a seeded source makes failures reproducible
					// locked runs a step and its check holding mu, and releases it if the step fails.
					locked := func(step func()) {
						mu.Lock()
						defer mu.Unlock()
						step()
					}
					for i := range 8 {
						name, t := fmt.Sprintf("%d-%d", w, i), []string{"a", "b"}[r.IntN(2)]
						requirements := []scheduling.Requirements{scheduling.NewLabelRequirements(map[string]string{"team": t})}
						var reservations QuotaReservations
						locked(func() {
							reservations, _ = quotas().Reserve(requirements, nodeResources("3"), nil)
							if reservations != nil {
								held[name] = live{team: t, cpu: 3}
							}
							check("reserve " + name)
						})
						if reservations == nil {
							continue
						}
						released := false
						locked(func() {
							if r.IntN(5) == 0 {
								reservations.Release()
								delete(held, name)
								check("release " + name)
								released = true
								return
							}
							for _, reservation := range reservations {
								reservation.Bind(name)
							}
							apply(quotaNodeClaim(name, t, ""))
							check("create " + name)
						})
						if released {
							continue
						}
						locked(func() {
							c := int64(1 + r.IntN(3))
							apply(quotaNodeClaim(name, t, fmt.Sprint(c)))
							delete(held, name)
							launched[name] = live{team: t, cpu: c}
							check("launch " + name)
						})
						locked(func() {
							remove(quotaNodeClaim(name, t, ""))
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
		// reservations, as a create through the overlay can: what NodeClaims count never exceeds a quota.
		It("should admit atomically under concurrency", func() {
			putQuota(capacityQuota("a", team("a"), "12"))
			putQuota(capacityQuota("all", nil, "20"))
			limits := map[string]resource.Quantity{"a": resource.MustParse("12"), "all": resource.MustParse("20")}
			var mu sync.Mutex
			var violations []string
			stop := quotas().quotas.Subscribe(func(c state.Change[string, *autoscalingv1beta1.CapacityQuota, CapacityQuotaFields, CapacityQuotaIntent]) {
				if limit := limits[c.Key]; c.New.Derived.Used.Cpu().Cmp(limit) > 0 {
					mu.Lock()
					defer mu.Unlock()
					violations = append(violations, fmt.Sprintf("quota %s: %s counted, over %s", c.Key, c.New.Derived.Used.Cpu(), limit.String()))
				}
			})
			defer stop()
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Go(func() {
					defer GinkgoRecover()
					for i := range 8 {
						name, t := fmt.Sprintf("%d-%d", w, i), []string{"a", "b"}[(w+i)%2]
						requirements := []scheduling.Requirements{scheduling.NewLabelRequirements(map[string]string{"team": t})}
						reservations, _ := quotas().Reserve(requirements, nodeResources("3"), nil)
						if reservations == nil {
							continue
						}
						apply(quotaNodeClaim(name, t, "2"))
						for _, reservation := range reservations {
							reservation.Bind(name)
						}
						remove(quotaNodeClaim(name, t, ""))
					}
				})
			}
			wg.Wait()
			mu.Lock()
			defer mu.Unlock()
			Expect(violations).To(BeEmpty())
			for name := range limits {
				Eventually(func() corev1.ResourceList { return used(name) }).Should(BeEmpty(), "quota %s's usage after every NodeClaim went away", name)
				Eventually(func() corev1.ResourceList { return reserved(name) }).Should(BeEmpty(), "quota %s's reservations after every NodeClaim went away", name)
			}
		})
	})
})

func cpu(q string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q)}
}

func team(t string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{"team": t}}
}

// capacityQuota is a CapacityQuota limiting the CPU of the nodes selector selects.
func capacityQuota(name string, selector *metav1.LabelSelector, cpuLimit string) *autoscalingv1beta1.CapacityQuota {
	return &autoscalingv1beta1.CapacityQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: autoscalingv1beta1.CapacityQuotaSpec{Selector: selector, Limits: autoscalingv1beta1.CapacityQuotaLimits{
			Resources: autoscalingv1beta1.ResourceList{autoscalingv1beta1.ResourceCPU: resource.MustParse(cpuLimit)},
		}},
	}
}

// quotaNodeClaim is a NodeClaim of team t, or of no team for "", launched with c CPU unless c is "".
func quotaNodeClaim(name, t, c string) *v1.NodeClaim {
	nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1.NodePoolLabelKey: "np"}}})
	nc.Status.ProviderID = ""
	if t != "" {
		nc.Labels["team"] = t
	}
	if c != "" {
		nc.Status.ProviderID = "fake://" + name
		nc.Status.Capacity = cpu(c)
	}
	return nc
}
