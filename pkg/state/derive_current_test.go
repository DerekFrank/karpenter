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
)

func pooled(s *pools) map[string]poolFields {
	got := map[string]poolFields{}
	for k, e := range s.List() {
		got[k] = e.Derived
	}
	return got
}

// staleRead reads key as an apply does, and returns whether the commit of that read, run later, commits.
func staleRead[K1, K2 comparable, O2, D2, I2, C any](d *Derivation[K1, K2, O2, D2, I2, C], key K1) func() bool {
	read, next, sel, contributes := d.read(key)
	return func() bool { return d.commit(key, read, next, sel, contributes) }
}

var _ = ginkgo.Describe("Derive commit-if-current", func() {
	ginkgo.It("should not commit a recompute from an entry the source has replaced", func() {
		nodeClaims, s, d := newStores()
		key := types.NamespacedName{Name: "a"}
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		commit := staleRead(d, key)
		put(nodeClaims, nodeClaim("a", "y", 2, "4"))
		Expect(commit()).To(BeFalse(), "a commit from the replaced entry, want it refused")
		Expect(pooled(s)).To(Equal(map[string]poolFields{"y": {poolUsage: poolUsage{CPU: 4, Count: 1}}}))
	})
	ginkgo.It("should not commit a recompute from before the source's removal", func() {
		nodeClaims, s, d := newStores()
		key := types.NamespacedName{Name: "a"}
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		commit := staleRead(d, key)
		remove(nodeClaims, key)
		Expect(commit()).To(BeFalse(), "a commit from the removed entry, want it refused")
		Expect(pooled(s)).To(BeEmpty(), "want the removal to hold")
	})
	ginkgo.It("should not commit a recompute that read a dependency from before the dependency changed", func() {
		nodeClaims, pools := newNodeClaims(), newPools()
		scale := NewStore[string, int64, struct{}, struct{}]()
		scale.Feed("scale", 1)
		d := Derive(nodeClaims.Reader, pools, poolOf, func(k types.NamespacedName, e nodeClaimEntry) usage {
			u := usageOf(k, e)
			f, _ := scale.Get("scale")
			u.CPU *= f.Object
			return u
		}, usageField, Reads(scale.Reader, func(types.NamespacedName, nodeClaimEntry) []string { return []string{"scale"} }))
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		commit := staleRead(d, types.NamespacedName{Name: "a"})
		scale.Feed("scale", 3)
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 6, Count: 1}}}), "the recompute the dependency's change triggers")
		Expect(commit()).To(BeFalse(), "a commit that read the dependency before it changed, want it refused")
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 6, Count: 1}}}), "want the recompute from the new dependency to hold")
	})
	ginkgo.It("should apply a key that drops and reappears in a derived store, and refuse a recompute from before it dropped", func() {
		nodeClaims, pools, _ := newStores()
		totals := newPools()
		d := Derive(pools.Reader, totals, func(string, Entry[string, poolFields, struct{}]) string { return "all" },
			func(_ string, e Entry[string, poolFields, struct{}]) usage {
				return usage{CPU: e.Derived.CPU, Count: 1}
			}, usageField)
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		commit := staleRead(d, "x")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		_, ok := pools.Get("x")
		Expect(ok).To(BeFalse(), "x once nothing contributes to it")
		put(nodeClaims, nodeClaim("b", "x", 2, "5"))
		Expect(commit()).To(BeFalse(), "a commit from before x dropped, want it refused")
		Expect(pooled(totals)).To(Equal(map[string]poolFields{"all": {poolUsage: poolUsage{CPU: 5, Count: 1}}}),
			"the totals once x reappears, want its new entry, not the recompute from before it dropped")
	})
})
