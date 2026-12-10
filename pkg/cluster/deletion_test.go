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
	"sync"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Deletion", func() {
	var s State
	// withinOne admits while at most one of the NodePool's nodes counts as disrupting, with the hold counted.
	withinOne := func(e nodepool.Entry) bool { return e.Derived.Disruption.Disrupting <= 1 }
	disruption := func() nodepool.Disruption { return state.DerivedOf(s.NodePools.Reader, "np").Disruption }
	deleting := func(name string) bool {
		e, _ := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		return nodeclaim.ViewOfNodeClaim(e).Deleting()
	}
	// reserveAndMark takes both of a candidate's holds, as the disruption queue does, and returns them, or nil if
	// either was refused.
	reserveAndMark := func(name string, ttl time.Duration) *nodepool.DisruptionHold {
		hold, ok := Deletion(s).Reserve(name, ttl, withinOne)
		if !ok || !hold.Mark(true) {
			return nil
		}
		return hold
	}
	const nodes = 16
	BeforeEach(func() {
		s = newSuiteState(testContext())
		for i := range nodes {
			apply(disruptableNodeClaim(fmt.Sprintf("nc-%d", i), true))
		}
		Eventually(func() int { return disruption().Nodes }).Should(Equal(nodes))
	})

	// Decisions race to mark distinct candidates against a budget of one: exactly one is marked, and what's counted
	// never exceeds the budget.
	It("should mark one candidate of many racing for a budget's last disruption", func() {
		var mu sync.Mutex
		var violations []string
		stop := statetest.Notified(s.NodePools.Source(nil), func(r reconcile.Request) {
			if e, _ := s.NodePools.Get(r.Name, client.UnsafeDisableDeepCopy); e.Derived.Disruption.Disrupting > 1 {
				d := e.Derived.Disruption.Disrupting
				mu.Lock()
				defer mu.Unlock()
				violations = append(violations, fmt.Sprintf("%d disrupting, over 1", d))
			}
		})
		defer stop()
		var marked []string
		var wg sync.WaitGroup
		for i := range nodes {
			wg.Go(func() {
				defer GinkgoRecover()
				name := fmt.Sprintf("nc-%d", i)
				if reserveAndMark(name, time.Hour) != nil {
					mu.Lock()
					defer mu.Unlock()
					marked = append(marked, name)
				}
			})
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		Expect(violations).To(BeEmpty())
		Expect(marked).To(HaveLen(1))
		Expect(disruption().Disrupting).To(Equal(1))
		for i := range nodes {
			name := fmt.Sprintf("nc-%d", i)
			Expect(deleting(name)).To(Equal(name == marked[0]), "NodeClaim %s deleting", name)
		}
	})
	It("should release the budget of a candidate refused its mark for a nomination", func() {
		nominate(s, testContext(), "nc-0")
		hold, ok := Deletion(s).Reserve("nc-0", time.Hour, withinOne)
		Expect(ok).To(BeTrue())
		Expect(disruption().Disrupting).To(Equal(1), "the budget held for the candidate")
		Expect(hold.Mark(true)).To(BeFalse(), "marked a nominated NodeClaim")
		Expect(deleting("nc-0")).To(BeFalse())
		Expect(disruption().Disrupting).To(BeZero(), "the refused candidate kept its budget")
		Expect(reserveAndMark("nc-1", time.Hour)).ToNot(BeNil())
	})
	It("should refuse a nomination onto a node marked for deletion, and hold none for it", func() {
		hold := reserveAndMark("nc-0", time.Hour)
		Expect(hold).ToNot(BeNil())
		Expect(Nomination(s).Nominate(testContext(), "nc-0", types.NamespacedName{Namespace: "default", Name: "pending"})).To(BeFalse(),
			"nominated a node marked for deletion")
		e, _ := s.NodeClaims.Get("nc-0", client.UnsafeDisableDeepCopy)
		Expect(nodeclaim.Nominated(e)).To(BeFalse())
		// Once the mark ends, the node is nominatable again.
		hold.Release()
		Expect(Nomination(s).Nominate(testContext(), "nc-0", types.NamespacedName{Namespace: "default", Name: "pending"})).To(BeTrue())
	})
	// A nomination and a deletion mark race for the same node, again and again: whichever lands first refuses the other,
	// so the node is never both nominated and marked.
	It("should never both nominate and mark a node", func() {
		for i := range 50 {
			pod := types.NamespacedName{Namespace: "default", Name: fmt.Sprint("pending-", i)}
			var nominated bool
			var mark *nodepool.DisruptionHold
			var wg sync.WaitGroup
			wg.Go(func() { nominated = Nomination(s).Nominate(testContext(), "nc-0", pod) })
			wg.Go(func() { mark = reserveAndMark("nc-0", time.Hour) })
			wg.Wait()
			Expect(!nominated || mark == nil).To(BeTrue(), "the node was both nominated and marked")
			e, _ := s.NodeClaims.Get("nc-0", client.UnsafeDisableDeepCopy)
			Expect(nodeclaim.Nominated(e) && nodeclaim.ViewOfNodeClaim(e).Deleting()).To(BeFalse())
			mark.Release()
			// The nomination lapses once its window passes, so that the next round races on a node nothing holds.
			env.Clock.Step(nodeclaim.NominationWindow(testContext()) + time.Second)
			Eventually(func() bool {
				e, _ := s.NodeClaims.Get("nc-0", client.UnsafeDisableDeepCopy)
				return nodeclaim.Nominated(e)
			}).Should(BeFalse())
		}
	})
	It("should end the budget hold once the deletion mark counts the candidate as disrupting", func() {
		// A DisruptionHold's two holds, taken apart, as Reserve and Mark take them.
		budget := Deletion(s).ReserveDisruption("nc-0", time.Hour, withinOne)
		Expect(budget).ToNot(BeNil())
		mark := Marks(s).Mark("nc-0", time.Hour, true)
		Expect(mark).ToNot(BeNil())
		Expect(disruption().Disrupting).To(Equal(1))
		// The budget hold ended when the mark covered it, so the mark alone keeps the candidate disrupting.
		mark.Release()
		Expect(deleting("nc-0")).To(BeFalse())
		Expect(disruption().Disrupting).To(BeZero(), "the budget hold outlived the mark that covered it")
	})
	It("should free the budget once the deletion mark expires", func() {
		Expect(reserveAndMark("nc-0", time.Minute)).ToNot(BeNil())
		Expect(reserveAndMark("nc-1", time.Minute)).To(BeNil(), "spent the budget's last disruption twice")
		env.Clock.Step(2 * time.Minute)
		Eventually(func() int { return disruption().Disrupting }).Should(BeZero())
		Expect(deleting("nc-0")).To(BeFalse())
		Expect(reserveAndMark("nc-1", time.Minute)).ToNot(BeNil())
	})
	It("should hold no budget for a candidate that counts toward none", func() {
		apply(disruptableNodeClaim("uninitialized", false))
		Eventually(func() bool { _, ok := s.NodeClaims.Get("uninitialized", client.UnsafeDisableDeepCopy); return ok }).Should(BeTrue())
		hold, ok := Deletion(s).Reserve("uninitialized", time.Hour, func(nodepool.Entry) bool { return false })
		Expect(ok).To(BeTrue(), "admitted a candidate that counts toward no budget")
		Expect(disruption()).To(Equal(nodepool.Disruption{Nodes: nodes, NotReady: nodes}), "held budget for a candidate that counts toward none")
		Expect(hold.Mark(true)).To(BeTrue())
		Expect(deleting("uninitialized")).To(BeTrue())
		Expect(disruption()).To(Equal(nodepool.Disruption{Nodes: nodes, NotReady: nodes}))
	})
	It("should be covered by the NodeClaim's deletion, never by its disruption condition", func() {
		hold := reserveAndMark("nc-0", time.Hour)
		Expect(hold).ToNot(BeNil())
		nc := disruptableNodeClaim("nc-0", true)
		nc.StatusConditions().SetTrue(v1.ConditionTypeDisruptionReason)
		apply(nc)
		Expect(deleting("nc-0")).To(BeTrue())

		marked := reserveAndMark("nc-1", time.Hour)
		Expect(marked).To(BeNil(), "admitted past the budget")
		hold.Release()
		Expect(deleting("nc-0")).To(BeFalse(), "the disruption condition covered the deletion mark")

		hold = reserveAndMark("nc-1", time.Hour)
		Expect(hold).ToNot(BeNil())
		nc = disruptableNodeClaim("nc-1", true)
		apply(nc)
		markDeleting(nc)
		Eventually(func() bool {
			e, _ := s.NodeClaims.Get("nc-1", client.UnsafeDisableDeepCopy)
			return bool(e.Derived.Deleting) && !e.Object.DeletionTimestamp.IsZero()
		}).Should(BeTrue())
		hold.Release()
		Expect(deleting("nc-1")).To(BeTrue(), "the deletion didn't cover the deletion mark")
	})
})

// disruptableNodeClaim is a launched NodeClaim of the NodePool np, initialized if initialized, without a Node.
func disruptableNodeClaim(name string, initialized bool) *v1.NodeClaim {
	nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1.NodePoolLabelKey: "np"}}})
	nc.Status.ProviderID = "fake://" + name
	if initialized {
		nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
	}
	return nc
}

var _ = Describe("Reboot disruption", func() {
	var s State
	withinOne := func(e nodepool.Entry) bool { return e.Derived.Disruption.Disrupting <= 1 }
	disruption := func() nodepool.Disruption { return state.DerivedOf(s.NodePools.Reader, "np").Disruption }
	BeforeEach(func() {
		s = newSuiteState(testContext())
		apply(disruptableNodeClaim("a", true), disruptableNodeClaim("b", true))
		Eventually(func() int { return disruption().Nodes }).Should(Equal(2))
	})
	It("should count a held reboot against the budget until its Rebooting condition covers it", func() {
		hold := Deletion(s).ReserveDisruption("a", nodepool.ReservationTTL, withinOne)
		Expect(hold).ToNot(BeNil())
		Expect(disruption().Disrupting).To(Equal(1))
		Expect(Deletion(s).ReserveDisruption("b", nodepool.ReservationTTL, withinOne)).To(BeNil(), "spent the budget's last disruption twice")

		nc := disruptableNodeClaim("a", true)
		nc.StatusConditions().SetTrueWithReason(v1.ConditionTypeRebooting, v1.RebootReasonRequested, "rebooting")
		apply(nc)
		// The Rebooting condition covered the hold, so releasing it changes nothing.
		hold.Release()
		Expect(disruption().Disrupting).To(Equal(1))
	})
	It("should free a held reboot's budget on Release", func() {
		hold := Deletion(s).ReserveDisruption("a", nodepool.ReservationTTL, withinOne)
		Expect(hold).ToNot(BeNil())
		hold.Release()
		Expect(disruption().Disrupting).To(BeZero())
		Expect(Deletion(s).ReserveDisruption("b", nodepool.ReservationTTL, withinOne)).ToNot(BeNil())
	})
})
