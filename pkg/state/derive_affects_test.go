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
	"fmt"
	"iter"
	"sync"
	"sync/atomic"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
)

// scales is a fed store of each pool's CPU scale, which a NodeClaim's usage of its pool multiplies its CPU by.
type scales = Store[string, int64, struct{}, struct{}]

// scaledUsage is a NodeClaim's usage of its pool, its CPU scaled by the pool's scale, 1 without one.
func scaledUsage(scale *scales) func(types.NamespacedName, nodeClaimEntry) usage {
	return func(k types.NamespacedName, e nodeClaimEntry) usage {
		u := usageOf(k, e)
		if f, ok := scale.Get(poolOf(k, e)); ok {
			u.CPU *= f.Object
		}
		return u
	}
}

// affectedBy returns the Affects callback that recomputes every NodeClaim of a pool whose scale changes, by a scan,
// counting its calls.
func affectedBy(nodeClaims *nodeClaimStore, calls *atomic.Int64) func(string, Entry[int64, struct{}, struct{}], Entry[int64, struct{}, struct{}]) iter.Seq[types.NamespacedName] {
	return func(pool string, old, new Entry[int64, struct{}, struct{}]) iter.Seq[types.NamespacedName] {
		calls.Add(1)
		return func(yield func(types.NamespacedName) bool) {
			if old.Object == new.Object {
				return
			}
			for k, e := range nodeClaims.List() {
				if poolOf(k, e) == pool && !yield(k) {
					return
				}
			}
		}
	}
}

var _ = ginkgo.Describe("Derive with Affects", func() {
	ginkgo.It("should recompute the sources a dep's change affects, and refuse a recompute that read the dep before it", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		var calls atomic.Int64
		d := Derive(nodeClaims.Reader, pools, poolOf, scaledUsage(scale), usageField, Affects(scale.Reader, affectedBy(nodeClaims, &calls)))
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("b", "y", 1, "4"))
		commit := staleRead(d, types.NamespacedName{Name: "a"})
		scale.Feed("x", 3)
		Expect(pooled(pools)).To(Equal(map[string]poolFields{"x": {poolUsage: poolUsage{CPU: 6, Count: 1}}, "y": {poolUsage: poolUsage{CPU: 4, Count: 1}}}),
			"the recompute the dep's change triggers, of x's NodeClaim alone")
		Expect(commit()).To(BeFalse(), "a commit that read the dep before it changed, want it refused")
		Expect(fields(pools, "x").CPU).To(Equal(int64(6)), "want the touched recompute to hold")

		scale.Feed("x", 0)
		Expect(fields(pools, "x").CPU).To(Equal(int64(2)), "x once its scale went")
	})
	ginkgo.It("should converge when the dep's changes are delivered out of order", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		// The first change's callback is held until the second's has run, so its touch comes last.
		first, second := make(chan struct{}), make(chan struct{})
		var held atomic.Bool
		Derive(nodeClaims.Reader, pools, poolOf, scaledUsage(scale), usageField, Affects(scale.Reader,
			func(pool string, old, new Entry[int64, struct{}, struct{}]) iter.Seq[types.NamespacedName] {
				if new.Object == 2 && held.CompareAndSwap(false, true) {
					close(first)
					<-second
				}
				return func(yield func(types.NamespacedName) bool) { yield(types.NamespacedName{Name: "a"}) }
			}))
		var wg sync.WaitGroup
		wg.Go(func() { scale.Feed("x", 2) })
		<-first
		scale.Feed("x", 5)
		Expect(fields(pools, "x").CPU).To(Equal(int64(10)), "after the later change, delivered first")
		close(second)
		wg.Wait()
		Expect(fields(pools, "x").CPU).To(Equal(int64(10)), "after the earlier change, delivered last: its recompute reads the scale as it is")
	})
	ginkgo.It("should converge under concurrent source and dep changes", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		var calls atomic.Int64
		Derive(nodeClaims.Reader, pools, poolOf, scaledUsage(scale), usageField, Affects(scale.Reader, affectedBy(nodeClaims, &calls)))
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Go(func() {
				for i := range 500 {
					put(nodeClaims, nodeClaim(fmt.Sprintf("nc-%d", i%30), fmt.Sprintf("pool-%d", (i+w)%3), uint64(i*4+w+1), "1")) //nolint:gosec
				}
			})
		}
		for w := range 2 {
			wg.Go(func() {
				for i := range 300 {
					scale.Feed(fmt.Sprintf("pool-%d", (i+w)%3), int64(1+(i*7+w)%4))
				}
			})
		}
		wg.Wait()
		for p := range 3 {
			pool := fmt.Sprintf("pool-%d", p)
			var want poolUsage
			for k, e := range nodeClaims.List() {
				if poolOf(k, e) == pool {
					want.CPU += scaledUsage(scale)(k, e).CPU
					want.Count++
				}
			}
			Expect(fields(pools, pool).poolUsage).To(Equal(want), "%s against a recount by the scales as they are", pool)
		}
	})
	ginkgo.It("should stop following the dep once removed", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		var calls atomic.Int64
		d := Derive(nodeClaims.Reader, pools, poolOf, scaledUsage(scale), usageField, Affects(scale.Reader, affectedBy(nodeClaims, &calls)))
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		scale.Feed("x", 2)
		Expect(calls.Load()).To(Equal(int64(1)))
		d.Remove()
		scale.Feed("x", 3)
		Expect(calls.Load()).To(Equal(int64(1)), "called once removed")
		Expect(pools.List()).To(BeEmpty())
	})
	ginkgo.It("should panic with FromObject", func() {
		nodeClaims, pools, scale := newNodeClaims(), newPools(), NewStore[string, int64, struct{}, struct{}]()
		var calls atomic.Int64
		Expect(func() {
			Derive(nodeClaims.Reader, pools, poolOf, scaledUsage(scale), usageField, FromObject(), Affects(scale.Reader, affectedBy(nodeClaims, &calls)))
		}).To(PanicWith(ContainSubstring("FromObject and Reads or Affects")))
	})
})
