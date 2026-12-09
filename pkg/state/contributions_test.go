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

package state

import (
	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

var _ = ginkgo.Describe("Contributions", func() {
	ginkgo.It("should keep the laws for a Count", func() {
		for _, base := range []int{0, 3, -2} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), base, Count(1), Count(1))
			statetest.ExpectContribution(ginkgo.GinkgoT(), base, Count(1), Count(0))
			statetest.ExpectContribution(ginkgo.GinkgoT(), base, Count(2), Count(5))
		}
		Expect(Count(1).Covers(Count(3))).To(BeTrue(), "a count that counts covers a hold")
		Expect(Count(-1).Covers(Count(1))).To(BeTrue(), "a count that counts covers a hold")
		Expect(Count(0).Covers(Count(1))).To(BeFalse(), "a zero count covered a hold")
	})
	ginkgo.It("should keep the laws for a Sum", func() {
		for _, base := range []float64{0, 1.5, -2} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), base, Sum(0.5), Sum(2))
			statetest.ExpectContribution(ginkgo.GinkgoT(), base, Sum(1), Sum(0))
		}
		Expect(Sum(0.5).Covers(Sum(2))).To(BeTrue(), "a sum that adds covers a hold")
		Expect(Sum(0).Covers(Sum(2))).To(BeFalse(), "a zero sum covered a hold")
	})
	ginkgo.It("should keep the laws for a Value from a field no other source sets", func() {
		statetest.ExpectContribution(ginkgo.GinkgoT(), "", Value[string]{V: "a"}, Value[string]{V: "b"})
		statetest.ExpectContribution(ginkgo.GinkgoT(), []string(nil), Value[[]string]{V: []string{"a"}}, Value[[]string]{V: nil})
		Expect(Value[string]{V: "a"}.Covers(Value[string]{V: "b"})).To(BeTrue(), "a value that isn't zero covers a hold")
		Expect(Value[string]{}.Covers(Value[string]{V: "b"})).To(BeFalse(), "the zero value covered a hold")
		Expect(Value[[]string]{V: []string{}}.Covers(Value[[]string]{})).To(BeTrue(), "an empty slice isn't the zero slice")
		Expect(Value[[]string]{}.Covers(Value[[]string]{V: []string{"a"}})).To(BeFalse(), "the zero value covered a hold")
	})
	ginkgo.It("should write only the field its Derive names", func() {
		nodeClaims, s := newNodeClaims(), newPools()
		DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf, func(types.NamespacedName, nodeClaimEntry) Count { return 1 },
			func(f *poolFields) *int { return &f.Count })
		DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf, func(k types.NamespacedName, e nodeClaimEntry) Count { return Count(usageOf(k, e).CPU) },
			func(f *poolFields) *int { return &f.Reserved })
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "x", 1, "4"))
		Expect(fields(s, "x")).To(Equal(poolFields{poolUsage: poolUsage{Count: 2}, Reserved: 6}))
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(fields(s, "x")).To(Equal(poolFields{poolUsage: poolUsage{Count: 1}, Reserved: 4}))
	})
	// A Value keeps the laws one contribution at a time, yet folds two sources into one key wrong: the first to leave
	// zeroes what the other still contributes. A many-to-one fold is a Count, a Sum or a contribution of its own.
	ginkgo.It("should break with two contributors to one key", func() {
		nodeClaims, s := newNodeClaims(), NewStore[string, string, linked]()
		DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf,
			func(k types.NamespacedName, _ nodeClaimEntry) Value[string] { return Value[string]{V: k.Name} }, linkedField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "x", 1, "2"))
		Expect(fields(s, "x").Node).To(Equal("b"), "the last to contribute overwrote the first")
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		e, ok := s.Get("x")
		Expect(ok).To(BeTrue(), "a still contributes to x")
		Expect(e.Derived.Node).To(BeEmpty(), "b's removal zeroed the field a still contributes \"a\" to")
	})
	ginkgo.It("should keep the laws for the specs' contributions", func() {
		statetest.ExpectContribution(ginkgo.GinkgoT(), poolUsage{CPU: 3, Count: 1}, usage{CPU: 2, Count: 1}, usage{CPU: 8, Count: 1})
		statetest.ExpectContribution(ginkgo.GinkgoT(), int64(5), poolCPU(2), poolCPU(7))
	})
})
