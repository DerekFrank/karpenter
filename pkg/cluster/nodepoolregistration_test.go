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
	"slices"
	"sync"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

// registrationNodeClassGeneration is the NodeClass generation outcomes are recorded against, unless a spec says
// otherwise.
const registrationNodeClassGeneration = 1

func newRegistrationState() (*nodepool.Store, *nodepool.Registrations) {
	st := newSuiteState(testContext())
	return st.NodePools, Registrations(st)
}

// registrationNodePool is a NodePool named name, which apply gives the API server's UID and generation.
func registrationNodePool(name string) *v1.NodePool {
	return test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name}})
}

// registration returns what's recorded on the NodePool's entry.
func registration(s *nodepool.Store, name string) nodepool.Registration {
	return nodepool.RegistrationOf(s.Reader, name)
}

func recordOutcome(rec *nodepool.Registrations, nodePool *v1.NodePool, registered bool) {
	outcome := nodepool.RegistrationOutcome{Registered: registered}
	if !registered {
		outcome.Reason, outcome.Message = "RegistrationFailed", "Failed to register node"
	}
	Expect(rec.Record(nodePool, registrationNodeClassGeneration, outcome)).To(Succeed())
}

func expectRegistration(s *nodepool.Store, nodePool *v1.NodePool, want nodepool.RegistrationStatus) {
	GinkgoHelper()
	Expect(nodepool.RegistrationHealthOf(s.Reader, nodePool, registrationNodeClassGeneration).Status).To(Equal(want), "RegistrationHealth(%s)", nodePool.Name)
}

// failures counts the failed outcomes.
func failures(outcomes []bool) int {
	n := 0
	for _, registered := range outcomes {
		if !registered {
			n++
		}
	}
	return n
}

var _ = Describe("NodePool Registration", func() {
	var s *nodepool.Store
	var rec *nodepool.Registrations
	var np *v1.NodePool
	BeforeEach(func() {
		s, rec = newRegistrationState()
		np = registrationNodePool("registration")
		// The registration record is kept for the NodePool while cluster state holds it.
		apply(np)
	})

	DescribeTable("should take the registration status from the newest outcomes",
		func(outcomes []bool, want nodepool.RegistrationStatus, kept []bool) {
			for _, registered := range outcomes {
				recordOutcome(rec, np, registered)
			}
			expectRegistration(s, np, want)
			Expect(slices.Equal(registration(s, np.Name).Outcomes, kept)).To(BeTrue(), "outcomes = %v, want %v", registration(s, np.Name).Outcomes, kept)
		},
		Entry("no outcomes", nil, nodepool.RegistrationUnknown, []bool(nil)),
		Entry("one success", []bool{true}, nodepool.RegistrationHealthy, []bool{true}),
		Entry("one failure", []bool{false}, nodepool.RegistrationUnknown, []bool{false}),
		Entry("a failure, then a success", []bool{false, true}, nodepool.RegistrationHealthy, []bool{false, true}),
		Entry("two failures", []bool{false, false}, nodepool.RegistrationUnhealthy, []bool{false, false}),
		Entry("two failures, then a success", []bool{false, false, true}, nodepool.RegistrationUnhealthy, []bool{false, false, true}),
		Entry("only the newest RegistrationBufferSize count", []bool{false, false, true, true, true}, nodepool.RegistrationHealthy, []bool{false, true, true, true}),
	)
	It("should keep the newest failure's reason and message", func() {
		Expect(rec.Record(np, registrationNodeClassGeneration, nodepool.RegistrationOutcome{Reason: "First", Message: "first"})).To(Succeed())
		Expect(rec.Record(np, registrationNodeClassGeneration, nodepool.RegistrationOutcome{Reason: "Second", Message: "second"})).To(Succeed())
		Expect(rec.Record(np, registrationNodeClassGeneration, nodepool.RegistrationOutcome{Registered: true})).To(Succeed())
		Expect(nodepool.RegistrationHealthOf(s.Reader, np, registrationNodeClassGeneration)).To(Equal(nodepool.RegistrationHealth{Status: nodepool.RegistrationUnhealthy, Reason: "Second", Message: "second"}))
	})
	It("should keep each NodePool's own outcomes", func() {
		a, b := registrationNodePool("a"), registrationNodePool("b")
		apply(a, b)
		recordOutcome(rec, a, true)
		recordOutcome(rec, b, false)
		recordOutcome(rec, b, false)
		expectRegistration(s, a, nodepool.RegistrationHealthy)
		expectRegistration(s, b, nodepool.RegistrationUnhealthy)
	})
	It("should never modify the outcomes a reader holds", func() {
		recordOutcome(rec, np, true)
		held := registration(s, np.Name).Outcomes
		copied := slices.Clone(held)
		recordOutcome(rec, np, false)
		Expect(held).To(Equal(copied), "outcomes a reader held changed")
	})
	It("should record every concurrent outcome", func() {
		// Each round records against a new NodePool spec, which starts with no outcomes, so every round races
		// RegistrationBufferSize records from none.
		for generation := int64(1); generation <= 200; generation++ {
			spec := np.DeepCopy()
			spec.Generation = generation
			var wg sync.WaitGroup
			for i := range nodepool.RegistrationBufferSize {
				wg.Go(func() { recordOutcome(rec, spec, i%2 == 0) })
			}
			wg.Wait()
			got := registration(s, np.Name)
			Expect(got.RegistrationKey).To(Equal(nodepool.RegistrationKeyOf(spec, registrationNodeClassGeneration)))
			Expect(got.Outcomes).To(HaveLen(nodepool.RegistrationBufferSize), "generation %d recorded %v, want every outcome", generation, got.Outcomes)
			Expect(failures(got.Outcomes)).To(Equal(nodepool.RegistrationBufferSize/2), "generation %d recorded %v, want every failure", generation, got.Outcomes)
			// Exactly half failed, which is unhealthy only if no outcome was lost.
			expectRegistration(s, spec, nodepool.RegistrationUnhealthy)
		}
	})
	DescribeTable("should start a new spec with no outcomes",
		func(change func(np *v1.NodePool, nodeClassGeneration int64) (*v1.NodePool, int64)) {
			recordOutcome(rec, np, false)
			recordOutcome(rec, np, false)
			expectRegistration(s, np, nodepool.RegistrationUnhealthy)

			changed, nodeClassGeneration := change(np.DeepCopy(), registrationNodeClassGeneration)
			Expect(nodepool.RegistrationHealthOf(s.Reader, changed, nodeClassGeneration).Status).To(Equal(nodepool.RegistrationUnknown), "the new spec counts the old spec's outcomes")
			Expect(rec.Record(changed, nodeClassGeneration, nodepool.RegistrationOutcome{Registered: true})).To(Succeed())
			Expect(nodepool.RegistrationHealthOf(s.Reader, changed, nodeClassGeneration).Status).To(Equal(nodepool.RegistrationHealthy))
			Expect(registration(s, np.Name).Outcomes).To(Equal([]bool{true}), "the new spec's record keeps the old spec's outcomes")
			Expect(registration(s, np.Name).Reason).To(BeEmpty(), "the new spec's record keeps the old spec's failure")
			// The old spec's outcomes are gone, not hidden.
			expectRegistration(s, np, nodepool.RegistrationUnknown)
		},
		Entry("on a NodePool generation change", func(np *v1.NodePool, nodeClassGeneration int64) (*v1.NodePool, int64) {
			np.Generation++
			return np, nodeClassGeneration
		}),
		Entry("on a NodeClass generation change", func(np *v1.NodePool, nodeClassGeneration int64) (*v1.NodePool, int64) {
			return np, nodeClassGeneration + 1
		}),
	)
	It("should ignore the outcomes of an earlier NodePool of the same name", func() {
		recordOutcome(rec, np, false)
		recordOutcome(rec, np, false)
		recreated := registrationNodePool(np.Name)
		recreated.UID, recreated.Generation = uuid.NewUUID(), 1
		// Read before cluster state sees it, the recreated NodePool ignores the earlier one's outcomes.
		expectRegistration(s, recreated, nodepool.RegistrationUnknown)
		remove(np)
		apply(recreated)
		recordOutcome(rec, recreated, true)
		expectRegistration(s, recreated, nodepool.RegistrationHealthy)
		// The earlier NodePool's outcomes are gone, not hidden.
		expectRegistration(s, np, nodepool.RegistrationUnknown)
		got := registration(s, np.Name)
		Expect(got.UID).To(Equal(recreated.UID), "Registration = %+v, want only the recreated NodePool's outcome", got)
		Expect(got.Outcomes).To(Equal([]bool{true}), "Registration = %+v, want only the recreated NodePool's outcome", got)
	})
	// A NodePool's outcomes drop with its entry, once the NodePool is gone or another NodePool takes its name, while
	// what's derived about the name stays.
	It("should go with its NodePool", func() {
		recordOutcome(rec, np, false)
		recordOutcome(rec, np, false)
		// An update of the same NodePool keeps them.
		updated := np.DeepCopy()
		updated.Labels["updated"] = "true"
		apply(updated)
		expectRegistration(s, np, nodepool.RegistrationUnhealthy)

		remove(np)
		Eventually(func() nodepool.Registration { return registration(s, np.Name) }).Should(BeZero(), "outcomes once the NodePool is gone, want none")
		_, ok := s.Get(np.Name)
		Expect(ok).To(BeFalse(), "a gone NodePool keeps its entry")
		Expect(apierrors.IsNotFound(rec.Record(np, registrationNodeClassGeneration, nodepool.RegistrationOutcome{Registered: true}))).To(BeTrue(), "a record for a NodePool cluster state doesn't hold, want NotFound")
		Expect(registration(s, np.Name)).To(BeZero(), "recorded an outcome for a NodePool cluster state doesn't hold")

		// A NodePool that replaces another under its name starts with none, though it keeps what the NodeClaims count.
		np = registrationNodePool(np.Name)
		apply(np)
		recordOutcome(rec, np, true)
		apply(test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "nc", Labels: map[string]string{v1.NodePoolLabelKey: np.Name}}}))
		replacement := registrationNodePool(np.Name)
		remove(np)
		apply(replacement)
		Eventually(func() []bool { return registration(s, np.Name).Outcomes }).Should(BeNil(), "outcomes once another NodePool took the name, want none")
		Eventually(func() int { return statetest.DerivedOf(s.Reader, np.Name).NodeClaims.Active }).Should(Equal(1), "once another NodePool took the name, want the counts kept")
	})
})
