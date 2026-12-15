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

	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"

	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"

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

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("CapacityQuota", func() {
	var s State
	BeforeEach(func() {
		s = newSuiteState(testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
	})
	quotas := func() *capacityquota.Store { return s.CapacityQuotas }
	// putQuota applies the CapacityQuota, which enforces it: its quota is derived from its spec.
	putQuota := func(q *autoscalingv1beta1.CapacityQuota) {
		GinkgoHelper()
		apply(q)
	}
	removeQuota := func(name string) {
		GinkgoHelper()
		remove(&autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	used := func(name string) corev1.ResourceList {
		return statetest.DerivedOf(quotas().Reader, name).Used.Resources
	}
	// without is the quota's Used without permits: what its NodeClaims and Nodes count alone.
	without := func(name string) corev1.ResourceList {
		e, _ := quotas().Get(name, state.WithoutPermits())
		return e.Derived.Used.Resources
	}
	// counted is the quota's Counted: what its NodeClaims and Nodes count by their status.capacity, an unlaunched
	// NodeClaim as a node.
	counted := func(name string) corev1.ResourceList {
		return statetest.DerivedOf(quotas().Reader, name).Counted.Resources
	}
	reserved := func(name string) corev1.ResourceList {
		return capacityquota.Permitted(quotas().Reader, name)
	}
	// held names each hold a spec reserves for a NodeClaim it never creates.
	var held atomic.Int64
	unnamed := func() string { return fmt.Sprint("never-created-", held.Add(1)) }
	// teamA is a NodeClaim of team a that hasn't launched.
	teamA := []scheduling.Requirements{scheduling.NewLabelRequirements(map[string]string{"team": "a"})}
	teamB := []scheduling.Requirements{scheduling.NewLabelRequirements(map[string]string{"team": "b"})}
	// registeredNode is the registered Node of the launched NodeClaim nc, with nc's labels and labels.
	registeredNode := func(nc *v1.NodeClaim, labels map[string]string) *corev1.Node {
		GinkgoHelper()
		stored := &v1.NodeClaim{}
		Expect(env.Client.Get(context.Background(), client.ObjectKeyFromObject(nc), stored)).To(Succeed())
		return test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{
			Name:            nc.Name,
			Labels:          lo.Assign(nc.Labels, map[string]string{v1.NodeRegisteredLabelKey: "true", corev1.LabelInstanceTypeStable: "x"}, labels),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "karpenter.sh/v1", Kind: "NodeClaim", Name: nc.Name, UID: stored.UID}},
		}, ProviderID: nc.Status.ProviderID, Capacity: nc.Status.Capacity})
	}

	It("should count launched NodeClaims against the quotas that select them", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("b", team("b"), "8"))
		apply(quotaNodeClaim("nc", "a", "4"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("4"))
		Eventually(func() corev1.ResourceList { return used("b") }).Should(BeEmpty())
	})
	It("should count a NodeClaim that hasn't launched as a node against every quota it may match, and against no limit", func() {
		putQuota(capacityQuota("zone-1", &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}}, "8"))
		putQuota(capacityQuota("b", team("b"), "8"))
		// The zone is open, so it may launch in test-zone-1; it has no team label, so it won't be team b's.
		apply(quotaNodeClaim("nc", "", ""))
		Eventually(func() corev1.ResourceList { return counted("zone-1") }).Should(HaveLen(1))
		Eventually(func() resource.Quantity { return counted("zone-1")[resources.Node] }).Should(BeComparableTo(resource.MustParse("1")))
		Expect(counted("b")).To(BeEmpty())
		// Until it launches, it counts nothing against a limit, where its permit counts in its place.
		Expect(used("zone-1")).To(BeEmpty())
		Expect(used("b")).To(BeEmpty())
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
		Expect(capacityquota.Quotas(quotas().Reader)).To(BeEmpty())
		Eventually(func() corev1.ResourceList { return used("q") }).Should(BeEmpty())

		// A CapacityQuota recreated under the name starts over at its first generation, and counts as a new quota.
		putQuota(capacityQuota("q", team("b"), "8"))
		Eventually(func() string { return cpuOf(used("q")).String() }).Should(Equal("2"))
		Expect(quotas().Synced()).To(BeTrue())
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamB, nodeResources("1"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
	})
	It("should enforce a quota once it's applied, derived onto its own entry, and drop it with its entry", func() {
		apply(quotaNodeClaim("nc", "a", "4"))
		apply(capacityQuota("q", team("a"), "8"))
		Expect(capacityquota.Quotas(quotas().Reader)).To(HaveLen(1), "applying the CapacityQuota enforces it")
		e, _ := quotas().Get("q")
		Expect(e.Derived.Enforced).To(BeIdenticalTo(capacityquota.Quotas(quotas().Reader)[0]), "the enforced quota is the CapacityQuota's derived field")
		Expect(quotas().Synced()).To(BeTrue())
		Expect(cpuOf(used("q")).String()).To(Equal("4"))

		// A status write leaves the generation, and so the enforced quota, as it was.
		withStatus := capacityQuota("q", team("a"), "8")
		withStatus.Status.Conditions = []metav1.Condition{{Type: autoscalingv1beta1.SelectorValidCondition, Status: metav1.ConditionTrue, Reason: "SelectorValid", LastTransitionTime: metav1.Now()}}
		apply(withStatus)
		Expect(capacityquota.Quotas(quotas().Reader)[0]).To(BeIdenticalTo(e.Derived.Enforced), "a status write rebuilt the enforced quota")

		remove(&autoscalingv1beta1.CapacityQuota{ObjectMeta: metav1.ObjectMeta{Name: "q"}})
		Expect(capacityquota.Quotas(quotas().Reader)).To(BeEmpty())
		Eventually(func() corev1.ResourceList { return used("q") }).Should(BeEmpty())
		Expect(quotas().Synced()).To(BeTrue())
	})
	It("should not enforce a quota with an invalid selector", func() {
		invalid := capacityQuota("q", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "team", Operator: "Bogus"}}}, "0")
		putQuota(invalid)
		Expect(capacityquota.SelectorError(invalid)).To(MatchError(ContainSubstring("Bogus")))
		e, ok := quotas().Get("q")
		Expect(ok).To(BeTrue())
		Expect(e.Derived.Enforced).To(BeNil())
		Expect(capacityquota.Quotas(quotas().Reader)).To(BeEmpty())
		Expect(quotas().Synced()).To(BeTrue())
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("1"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).To(BeNil())
	})
	It("should count what a quota created after start selects in the commit that enforces it, then enforce it", func() {
		apply(quotaNodeClaim("nc-a", "a", "4"))
		Expect(quotas().Synced()).To(BeTrue())
		// Each change of the quota that enforces it already counts the NodeClaims it selects, so no reservation sees it
		// enforced without them.
		var seen []string
		stop := statetest.Notified(quotas().Source(nil), func(r reconcile.Request) {
			if e, ok := quotas().Get(r.Name); ok && e.Derived.Enforced != nil {
				seen = append(seen, cpuOf(e.Derived.Used.Resources).String())
			}
		})
		putQuota(capacityQuota("q", team("a"), "8"))
		stop()
		Expect(seen).ToNot(BeEmpty(), "the quota wasn't enforced")
		Expect(seen).To(HaveEach("4"), "the quota was enforced before it counted what it selects")
		Expect(quotas().Synced()).To(BeTrue())
		Expect(cpuOf(used("q")).String()).To(Equal("4"))
		_, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("5"), nil)
		Expect(refused).To(Equal(&capacityquota.Refusal{Quota: "q"}), "admitted over the quota's limit")
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("4"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
	})
	// startupQuotas are CapacityQuotas the API server holds before cluster state starts, over the NodeClaims nc-a and
	// nc-b, of teams a and b, which use 4 and 2 CPU.
	startupQuotas := func() {
		GinkgoHelper()
		apply(quotaNodeClaim("nc-a", "a", "4"), quotaNodeClaim("nc-b", "b", "2"))
		apply(capacityQuota("a", team("a"), "8"), capacityQuota("b", team("b"), "8"), capacityQuota("all", nil, "8"))
	}
	// expectStartupQuotasEnforced expects every startup quota derived and counting what it selects, read once,
	// without waiting: what a controller sees once the state is hydrated and it runs.
	expectStartupQuotasEnforced := func(st State) {
		GinkgoHelper()
		Expect(lo.Map(capacityquota.Quotas(st.CapacityQuotas.Reader), func(q *capacityquota.Quota, _ int) string { return q.Name })).To(Equal([]string{"a", "all", "b"}))
		Expect(cpuOf(statetest.DerivedOf(st.CapacityQuotas.Reader, "a").Used.Resources).String()).To(Equal("4"))
		Expect(cpuOf(statetest.DerivedOf(st.CapacityQuotas.Reader, "b").Used.Resources).String()).To(Equal("2"))
		Expect(cpuOf(statetest.DerivedOf(st.CapacityQuotas.Reader, "all").Used.Resources).String()).To(Equal("6"))
		reservations, refused := QuotaUsage(st).RequestPermit(unnamed(), teamA, nodeResources("2"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
		reservations.Surrender()
		_, refused = QuotaUsage(st).RequestPermit(unnamed(), teamA, nodeResources("3"), nil)
		Expect(refused).To(Equal(&capacityquota.Refusal{Quota: "all"}), "admitted over the cluster-wide quota's limit")
	}
	It("should be synced only once every CapacityQuota that existed before it started is derived and counting", func() {
		startupQuotas()
		// The CapacityQuota informer hasn't synced as cluster state is built, as before its first List.
		gated := testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}})
		overlaid, synced := env.UnsyncedOverlay(gated, Kinds(gated), &autoscalingv1beta1.CapacityQuota{})
		restarted := New(gated, env.Clock, overlaid, fake.NewCloudProvider())
		DeferCleanup(restarted.Close)
		c := restarted.CapacityQuotas
		Expect(c.Synced()).To(BeFalse())
		Expect(capacityquota.Quotas(c.Reader)).To(BeEmpty())

		ctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		// The store starts as State.RegisterHydrators' runnable, and the gate State.RegisterControllers holds a controller
		// behind waits for it to sync.
		go func() { _ = c.Start(ctx) }()
		Consistently(c.Synced, "300ms").Should(BeFalse(), "synced before the CapacityQuota source did")
		synced()
		Eventually(c.Synced).Should(BeTrue())
		expectStartupQuotasEnforced(restarted)
	})
	It("should be synced at once, with every CapacityQuota derived and counting, when built over sources that synced before it", func() {
		startupQuotas()
		// A quota the store held as it was built counts what it selects in the commit that enforces it.
		restarted := newSuiteState(testContext(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
		Expect(restarted.CapacityQuotas.Synced()).To(BeTrue())
		expectStartupQuotasEnforced(restarted)
	})
	It("should reserve against every quota a NodeClaim may match, in name order, and hold none when one refuses", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("all", nil, "10"))
		apply(quotaNodeClaim("nc", "b", "6"))
		Eventually(func() string { return cpuOf(used("all")).String() }).Should(Equal("6"))

		// Fits team a's quota, but not the cluster-wide one, so it holds against neither.
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("6"), nil)
		Expect(refused).To(Equal(&capacityquota.Refusal{Quota: "all"}))
		Expect(reservations).To(BeNil())
		Expect(reserved("a")).To(BeEmpty())

		reservations, refused = QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("4"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
		Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("4"))
		Eventually(func() string { return cpuOf(reserved("all")).String() }).Should(Equal("4"))
		// Held is Used, 6 counted and 4 held, less the 6 counted alone.
		Expect(cpuOf(used("all")).String()).To(Equal("10"))
		Expect(cpuOf(without("all")).String()).To(Equal("6"))
		reservations.Surrender()
		Expect(reserved("a")).To(BeEmpty())
		Expect(reserved("all")).To(BeEmpty())
	})
	It("should hold for a NodeClaim until its launched capacity counts", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		reservation, _ := QuotaUsage(s).RequestPermit("nc", teamA, nodeResources("8"), nil)
		Expect(reservation).ToNot(BeNil())
		apply(quotaNodeClaim("nc", "a", ""))
		Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("8"))
		// The NodeClaim counts its resources.Node alone, as what's permitted for it does, so Permitted drops the resources.Node
		// it holds none of beyond it.
		Expect(counted("a")).To(HaveKey(resources.Node))
		Expect(reserved("a")).ToNot(HaveKey(resources.Node))

		apply(quotaNodeClaim("nc", "a", "2"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("2"))
		Eventually(func() corev1.ResourceList { return reserved("a") }).Should(BeEmpty())
	})
	It("should end a permit once its NodeClaim launches, and stop counting it once its Node registers where the quota doesn't select it", func() {
		putQuota(capacityQuota("zone-1", &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}}, "8"))
		reservation, _ := QuotaUsage(s).RequestPermit("nc", []scheduling.Requirements{scheduling.NewRequirements()}, nodeResources("8"), nil)
		Expect(reservation).ToNot(BeNil())
		apply(quotaNodeClaim("nc", "", ""))
		launched := quotaNodeClaim("nc", "", "2")
		launched.Labels[corev1.LabelTopologyZone] = "test-zone-2"
		apply(launched)
		// Until its Node registers, the NodeClaim is counted by its requirements, which leave its zone open.
		Eventually(func() string { return cpuOf(used("zone-1")).String() }).Should(Equal("2"))
		Eventually(func() corev1.ResourceList { return reserved("zone-1") }).Should(BeEmpty())

		apply(registeredNode(launched, map[string]string{corev1.LabelTopologyZone: "test-zone-2"}))
		Eventually(func() corev1.ResourceList { return used("zone-1") }).Should(BeEmpty())
	})
	It("should end a permit whose NodeClaim goes before it launches", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		reservation, _ := QuotaUsage(s).RequestPermit("nc", teamA, nodeResources("8"), nil)
		Expect(reservation).ToNot(BeNil())
		apply(quotaNodeClaim("nc", "a", ""))
		Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("8"))
		remove(quotaNodeClaim("nc", "a", ""))
		Eventually(func() corev1.ResourceList { return used("a") }).Should(BeEmpty(), "permitted for a NodeClaim that went")
	})
	DescribeTable("should keep a permit whose NodeClaim starts deleting before it launches until the NodeClaim goes or its Until",
		func(startDeleting func(*v1.NodeClaim)) {
			putQuota(capacityQuota("a", team("a"), "8"))
			reservation, _ := QuotaUsage(s).RequestPermit("nc", teamA, nodeResources("8"), nil)
			Expect(reservation).ToNot(BeNil())
			apply(quotaNodeClaim("nc", "a", ""))
			Eventually(func() string { return cpuOf(reserved("a")).String() }).Should(Equal("8"))
			startDeleting(quotaNodeClaim("nc", "a", ""))
			Eventually(func() corev1.ResourceList { return counted("a") }).Should(BeEmpty())
			Expect(cpuOf(used("a")).String()).To(Equal("8"), "ended the permit of a NodeClaim that's deleting")
			Expect(reserved("a")).To(BeComparableTo(nodeResources("8")))
			env.Clock.Step(lifecycle.LaunchTimeout - 1)
			Expect(cpuOf(used("a")).String()).To(Equal("8"), "ended the permit before its Until")
			env.Clock.Step(1)
			Expect(used("a")).To(BeEmpty())
			Expect(reserved("a")).To(BeEmpty())
		},
		Entry("when it's disrupted", func(nc *v1.NodeClaim) {
			nc.Status.Conditions = []status.Condition{{Type: v1.ConditionTypeDisruptionReason, Status: metav1.ConditionTrue, Reason: "Drifted", LastTransitionTime: metav1.Now()}}
			apply(nc)
		}),
		Entry("when it's deleted", func(nc *v1.NodeClaim) { markDeleting(nc) }),
	)
	It("should end a permit against a quota once the quota goes", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("all", nil, "8"))
		reservation, _ := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("8"), nil)
		Expect(reservation).ToNot(BeNil())
		removeQuota("a")
		Eventually(func() corev1.ResourceList { return used("a") }).Should(BeEmpty(), "permitted against a quota that went")
		Expect(cpuOf(reserved("all")).String()).To(Equal("8"), "ended the permit against a quota that stayed")
		putQuota(capacityQuota("a", team("a"), "8"))
		Eventually(quotas().Synced).Should(BeTrue())
		Consistently(func() corev1.ResourceList { return used("a") }).Should(BeEmpty(), "a recreated quota counted a permit against the quota it replaced")
	})
	It("should credit the NodeClaims a replacement replaces", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		apply(quotaNodeClaim("candidate", "a", "8"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("8"))
		_, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("8"), nil)
		Expect(refused).To(Equal(&capacityquota.Refusal{Quota: "a"}))
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("8"), []string{"candidate"})
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
	})
	It("should keep the reservations against a quota whose limits change, and admit against the new limits", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		reservations, _ := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("8"), nil)
		Expect(reservations).ToNot(BeNil())
		putQuota(capacityQuota("a", team("a"), "16"))
		Expect(cpuOf(reserved("a")).String()).To(Equal("8"), "the reservation, held across the quota's change")
		_, refused := QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("16"), nil)
		Expect(refused).To(Equal(&capacityquota.Refusal{Quota: "a"}))
		reservations, refused = QuotaUsage(s).RequestPermit(unnamed(), teamA, nodeResources("8"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
	})
	It("should move what a quota counts to its new selector's NodeClaims in the commit that enforces the selector, and admit against it", func() {
		putQuota(capacityQuota("q", team("a"), "8"))
		apply(quotaNodeClaim("nc-a", "a", "4"))
		apply(quotaNodeClaim("nc-b", "b", "2"))
		Eventually(func() string { return cpuOf(used("q")).String() }).Should(Equal("4"))
		first := capacityquota.Quotas(quotas().Reader)[0].Generation()
		// Each change of the quota that enforces the new selector already counts what it selects, and not what the old
		// one did.
		var seen []string
		stop := statetest.Notified(quotas().Source(nil), func(r reconcile.Request) {
			if e, ok := quotas().Get(r.Name); ok && e.Derived.Enforced != nil && e.Derived.Enforced.Generation() > first {
				seen = append(seen, cpuOf(e.Derived.Used.Resources).String())
			}
		})
		putQuota(capacityQuota("q", team("b"), "8"))
		stop()
		Expect(seen).ToNot(BeEmpty(), "the new selector wasn't enforced")
		Expect(seen).To(HaveEach("2"), "the new selector was enforced before it counted what it selects")
		Expect(quotas().Synced()).To(BeTrue())
		Expect(cpuOf(used("q")).String()).To(Equal("2"))
		reservations, refused := QuotaUsage(s).RequestPermit(unnamed(), teamB, nodeResources("1"), nil)
		Expect(refused).To(BeNil())
		Expect(reservations).ToNot(BeNil())
	})
	It("should move a relabeled Node's usage between quotas without admission, over a limit if it must", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("b", team("b"), "1"))
		node := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: "relabeled", Labels: map[string]string{"team": "a"}}, Capacity: cpu("6")})
		apply(node)
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("6"))
		node.Labels["team"] = "b"
		apply(node)
		Eventually(func() string { return cpuOf(used("b")).String() }).Should(Equal("6"), "b counts what was relabeled into it, over its limit")
		Expect(used("a")).To(BeEmpty())
	})
	It("should count a node against every quota that selects it", func() {
		putQuota(capacityQuota("a", team("a"), "8"))
		putQuota(capacityQuota("all", nil, "8"))
		putQuota(capacityQuota("b", team("b"), "8"))
		apply(quotaNodeClaim("nc", "a", "4"))
		Eventually(func() string { return cpuOf(used("a")).String() }).Should(Equal("4"))
		Eventually(func() string { return cpuOf(used("all")).String() }).Should(Equal("4"))
		Expect(used("b")).To(BeEmpty())
	})
	It("should count an in-flight NodeClaim by its requirements, then by its Node's labels once it registers", func() {
		zone := func(z string) *metav1.LabelSelector {
			return &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelTopologyZone: z}}
		}
		putQuota(capacityQuota("zone-1", zone("test-zone-1"), "8"))
		putQuota(capacityQuota("zone-2", zone("test-zone-2"), "8"))
		putQuota(capacityQuota("zone-3", zone("test-zone-3"), "8"))
		nc := quotaNodeClaim("nc", "a", "2")
		nc.Spec.Requirements = append(nc.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{
			Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1", "test-zone-2"}})
		apply(nc)
		Eventually(func() string { return cpuOf(used("zone-1")).String() }).Should(Equal("2"))
		Eventually(func() string { return cpuOf(used("zone-2")).String() }).Should(Equal("2"))
		Expect(used("zone-3")).To(BeEmpty(), "counted where its requirements rule it out")

		apply(registeredNode(nc, map[string]string{corev1.LabelTopologyZone: "test-zone-2", "team": "a"}))
		Eventually(func() corev1.ResourceList { return used("zone-1") }).Should(BeEmpty())
		Expect(cpuOf(used("zone-2")).String()).To(Equal("2"))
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
						g.Expect(cpuOf(without(name)).Value()).To(Equal(counted), "after %s, quota %s counted", step, name)
						g.Expect(cpuOf(used(name)).Value()).To(Equal(counted+holding), "after %s, quota %s counted and held", step, name)
						g.Expect(cpuOf(reserved(name)).Value()).To(Equal(holding), "after %s, quota %s held", step, name)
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
						var reservations *state.Permit
						locked(func() {
							reservations, _ = QuotaUsage(s).RequestPermit(name, requirements, nodeResources("3"), nil)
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
								reservations.Surrender()
								delete(held, name)
								check("release " + name)
								released = true
								return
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
		// Reservers race without serializing, each creating its NodeClaim launched, as a create through the overlay can:
		// what's counted and held never exceeds a quota.
		It("should admit atomically under concurrency", func() {
			putQuota(capacityQuota("a", team("a"), "12"))
			putQuota(capacityQuota("all", nil, "20"))
			limits := map[string]resource.Quantity{"a": resource.MustParse("12"), "all": resource.MustParse("20")}
			var mu sync.Mutex
			var violations []string
			stop := statetest.Notified(quotas().Source(nil), func(r reconcile.Request) {
				e, _ := quotas().Get(r.Name)
				if limit := limits[r.Name]; cpuOf(e.Derived.Used.Resources).Cmp(limit) > 0 {
					mu.Lock()
					defer mu.Unlock()
					violations = append(violations, fmt.Sprintf("quota %s: %s counted, over %s", r.Name, cpuOf(e.Derived.Used.Resources), limit.String()))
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
						reservation, _ := QuotaUsage(s).RequestPermit(name, requirements, nodeResources("3"), nil)
						if reservation == nil {
							continue
						}
						apply(quotaNodeClaim(name, t, "2"))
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

// quotaNodeClaim is a NodeClaim of team t, or of no team for "", launched with c CPU unless c is "", with its labels in
// its requirements, as the provisioner makes them.
func quotaNodeClaim(name, t, c string) *v1.NodeClaim {
	nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1.NodePoolLabelKey: "np"}}})
	nc.Status.ProviderID = ""
	if t != "" {
		nc.Labels["team"] = t
	}
	// The provisioner folds a NodeClaim's labels into its requirements, which carry them until its Node registers.
	nc.Spec.Requirements = nil
	for _, key := range slices.Sorted(maps.Keys(nc.Labels)) {
		value := nc.Labels[key]
		nc.Spec.Requirements = append(nc.Spec.Requirements, v1.NodeSelectorRequirementWithMinValues{Key: key, Operator: corev1.NodeSelectorOpIn, Values: []string{value}})
	}
	if c != "" {
		nc.Status.ProviderID = "fake://" + name
		nc.Status.Capacity = cpu(c)
	}
	return nc
}
