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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Nomination", func() {
	var s State
	nominated := func(name string) bool {
		e, _ := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		return nodeclaim.Nominated(e)
	}
	nominations := func(name string) int {
		e, _ := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		return int(e.Derived.Nominations)
	}
	BeforeEach(func() {
		s = newSuiteState(testContext())
		apply(disruptableNodeClaim("a", true), disruptableNodeClaim("b", true))
		Eventually(func() bool { _, ok := s.NodeClaims.Get("b", client.UnsafeDisableDeepCopy); return ok }).Should(BeTrue())
	})

	It("should count each pod a pass nominates a node for, until the nomination window lapses", func() {
		ctx := testContext()
		Expect(Nomination(s).Nominate(ctx, "a", types.NamespacedName{Namespace: "default", Name: "p1"}, types.NamespacedName{Namespace: "default", Name: "p2"})).To(BeTrue())
		Expect(nominations("a")).To(Equal(2))
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(nominated("a")).To(BeTrue())
		env.Clock.Step(nodeclaim.NominationWindow(ctx)/2 + 1)
		Expect(nominated("a")).To(BeFalse())
	})
	It("should extend a pod's nomination of the same node without notifying", func() {
		ctx := testContext()
		pod := types.NamespacedName{Namespace: "default", Name: "p1"}
		Expect(Nomination(s).Nominate(ctx, "a", pod)).To(BeTrue())
		var changes atomic.Int64
		stop := statetest.Notified(s.NodeClaims.Source(nil), func(reconcile.Request) { changes.Add(1) })
		defer stop()
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(Nomination(s).Nominate(ctx, "a", pod)).To(BeTrue())
		Expect(changes.Load()).To(BeZero(), "re-nominating notified")
		// The second nomination holds a whole window from when it was made.
		env.Clock.Step(nodeclaim.NominationWindow(ctx)/2 + 1)
		Expect(nominated("a")).To(BeTrue())
		env.Clock.Step(nodeclaim.NominationWindow(ctx) / 2)
		Expect(nominated("a")).To(BeFalse())
	})
	It("should move a pod's nomination to the node a later pass places it on", func() {
		ctx := testContext()
		pod := types.NamespacedName{Namespace: "default", Name: "p1"}
		Expect(Nomination(s).Nominate(ctx, "a", pod)).To(BeTrue())
		Expect(Nomination(s).Nominate(ctx, "b", pod)).To(BeTrue())
		Expect(nominated("a")).To(BeFalse())
		Expect(nominated("b")).To(BeTrue())
	})
	It("should nominate an in-flight NodeClaim, with no Node", func() {
		nc := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "in-flight", Labels: map[string]string{v1.NodePoolLabelKey: "np"}}})
		nc.Status.ProviderID = ""
		apply(nc)
		Eventually(func() bool { _, ok := s.NodeClaims.Get("in-flight", client.UnsafeDisableDeepCopy); return ok }).Should(BeTrue())
		e, _ := s.NodeClaims.Get("in-flight", client.UnsafeDisableDeepCopy)
		Expect(nodeclaim.InFlight(e)).To(BeTrue())
		Expect(Nomination(s).Nominate(testContext(), "in-flight", types.NamespacedName{Namespace: "default", Name: "p1"})).To(BeTrue())
		Expect(nominated("in-flight")).To(BeTrue())
	})
	It("should end a pod's nomination once the pod is gone", func() {
		pod := test.Pod()
		apply(pod)
		Eventually(func() bool {
			_, ok := s.Pods.Get(client.ObjectKeyFromObject(pod), client.UnsafeDisableDeepCopy)
			return ok
		}).Should(BeTrue())
		Expect(Nomination(s).Nominate(testContext(), "a", client.ObjectKeyFromObject(pod))).To(BeTrue())
		Expect(nominated("a")).To(BeTrue())
		remove(pod)
		Eventually(func() bool { return nominated("a") }).Should(BeFalse())
	})
	It("should nominate nothing for a NodeClaim cluster state doesn't hold", func() {
		Expect(Nomination(s).Nominate(testContext(), "missing", types.NamespacedName{Namespace: "default", Name: "p1"})).To(BeFalse())
	})
})
