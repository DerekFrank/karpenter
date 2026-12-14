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
	"sync/atomic"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Nomination", func() {
	var s State
	nominated := func(name string) bool {
		e, _ := s.NodeClaims.Get(name)
		return nodeclaim.Nominated(e)
	}
	BeforeEach(func() {
		s = newSuiteState(testContext())
		apply(disruptableNodeClaim("a", true), disruptableNodeClaim("b", true))
		Eventually(func() bool { _, ok := s.NodeClaims.Get("b"); return ok }).Should(BeTrue())
	})

	It("should nominate a node until the nomination window lapses", func() {
		ctx := testContext()
		Expect(Nomination(s).Nominate(ctx, "a")).To(BeTrue())
		Expect(nominated("a")).To(BeTrue())
		Expect(nominated("b")).To(BeFalse())
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(nominated("a")).To(BeTrue())
		env.Clock.Step(nodeclaim.NominationWindow(ctx)/2 + 1)
		Expect(nominated("a")).To(BeFalse())
	})
	It("should extend a nomination of the same node without notifying", func() {
		ctx := testContext()
		Expect(Nomination(s).Nominate(ctx, "a")).To(BeTrue())
		var changes atomic.Int64
		stop := statetest.Notified(s.NodeClaims.Source(nil), func(reconcile.Request) { changes.Add(1) })
		defer stop()
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(Nomination(s).Nominate(ctx, "a")).To(BeTrue())
		Expect(changes.Load()).To(BeZero(), "re-nominating notified")
		// The second nomination holds a whole window from when it was made.
		env.Clock.Step(nodeclaim.NominationWindow(ctx)/2 + 1)
		Expect(nominated("a")).To(BeTrue())
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(nominated("a")).To(BeFalse())
	})
	It("should nominate an in-flight NodeClaim, with no Node", func() {
		nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "in-flight", Labels: map[string]string{v1.NodePoolLabelKey: "np"}}})
		nc.Status.ProviderID = ""
		apply(nc)
		Eventually(func() bool { _, ok := s.NodeClaims.Get("in-flight"); return ok }).Should(BeTrue())
		e, _ := s.NodeClaims.Get("in-flight")
		Expect(nodeclaim.InFlight(e)).To(BeTrue())
		Expect(Nomination(s).Nominate(testContext(), "in-flight")).To(BeTrue())
		Expect(nominated("in-flight")).To(BeTrue())
	})
	It("should end a nomination once its NodeClaim is gone, and not carry it to a NodeClaim of the name", func() {
		Expect(Nomination(s).Nominate(testContext(), "a")).To(BeTrue())
		Expect(nominated("a")).To(BeTrue())
		nc := disruptableNodeClaim("a", true)
		remove(nc)
		Eventually(func() bool { _, ok := s.NodeClaims.Get("a"); return ok }).Should(BeFalse())
		apply(disruptableNodeClaim("a", true))
		Eventually(func() bool { _, ok := s.NodeClaims.Get("a"); return ok }).Should(BeTrue())
		Expect(nominated("a")).To(BeFalse())
	})
	It("should nominate nothing for a NodeClaim cluster state doesn't hold", func() {
		Expect(Nomination(s).Nominate(testContext(), "missing")).To(BeFalse())
	})
})
