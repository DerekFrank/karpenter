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
	"maps"
	"math/rand/v2"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

// weight is a Keyed value that compares itself.
type weight int

func (c weight) Equal(o weight) bool { return c == o }

// mapOf returns m as a Go map.
func mapOf[K comparable, V any](m Map[K, V]) map[K]V {
	out := map[K]V{}
	for k, v := range m.All() {
		Expect(out).NotTo(HaveKey(k), "All yields each key once")
		out[k] = v
	}
	return out
}

func equalWeights(a, b Map[string, weight]) bool { return a.Equal(b, weight.Equal) }

var _ = ginkgo.Describe("Map", func() {
	ginkgo.It("should hold what a Go map holds through a random history, and leave each earlier version as it was", func() {
		r := rand.New(rand.NewPCG(1, 9)) //nolint:gosec // a seeded source makes failures reproducible
		var m Map[int, int]
		want := map[int]int{}
		type version struct {
			m    Map[int, int]
			want map[int]int
		}
		var versions []version
		for i := range 20000 {
			// Few keys at first, then many, so that the trie grows, shrinks and grows again.
			k := r.IntN(1 + (i/50)%1200)
			if r.IntN(3) == 0 {
				m = m.Delete(k)
				delete(want, k)
			} else {
				m = m.Set(k, i)
				want[k] = i
			}
			if i%997 == 0 {
				versions = append(versions, version{m: m, want: maps.Clone(want)})
			}
		}
		Expect(m.Len()).To(Equal(len(want)))
		Expect(mapOf(m)).To(Equal(want))
		for k := range 1300 {
			v, ok := m.Get(k)
			wv, wok := want[k]
			Expect(ok).To(Equal(wok), "key %d", k)
			Expect(v).To(Equal(wv), "key %d", k)
		}
		for _, v := range versions {
			Expect(v.m.Len()).To(Equal(len(v.want)))
			Expect(mapOf(v.m)).To(Equal(v.want), "a later Set or Delete changed an earlier map")
		}
	})
	ginkgo.It("should keep keys whose whole hashes collide apart, and split a leaf whose hash differs", func() {
		var root *mapNode[string, int]
		set := func(key string, hash uint64, val int) {
			root, _ = root.set(mapEntry[string, int]{hash: hash, key: key, val: val}, 0)
		}
		// a and b collide on every bit; c shares their first two levels and differs below.
		set("a", 0b00001_00001, 1)
		set("b", 0b00001_00001, 2)
		set("c", 0b00010_00001, 3)
		set("a", 0b00001_00001, 4)
		got := map[string]int{}
		root.all(func(k string, v int) bool { got[k] = v; return true })
		Expect(got).To(Equal(map[string]int{"a": 4, "b": 2, "c": 3}))
		root, _ = root.delete(0b00010_00001, "c", 0)
		Expect(root.entries).To(HaveLen(2), "the colliding leaf collapsed back into the root once c went")
		root, _ = root.delete(0b00001_00001, "a", 0)
		root, _ = root.delete(0b00001_00001, "b", 0)
		Expect(root).To(BeNil())
	})
	ginkgo.It("should compare by keys and values", func() {
		a := Map[string, weight]{}.Set("x", 1).Set("y", 2)
		b := Map[string, weight]{}.Set("y", 2).Set("x", 1)
		Expect(equalWeights(a, b)).To(BeTrue())
		Expect(equalWeights(a, b.Set("x", 3))).To(BeFalse())
		Expect(equalWeights(a, b.Delete("x").Set("z", 1))).To(BeFalse())
	})
})

var _ = ginkgo.Describe("Keyed", func() {
	ginkgo.It("should keep the laws", func() {
		for _, base := range []Map[string, weight]{{}, Map[string, weight]{}.Set("other", 7)} {
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), equalWeights, base, Keyed[string, weight]{Key: "a", Value: 1, Set: true}, Keyed[string, weight]{Key: "a", Value: 2, Set: true})
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), equalWeights, base, Keyed[string, weight]{Key: "a", Value: 1, Set: true}, Keyed[string, weight]{})
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), equalWeights, base, Keyed[string, weight]{Key: "a", Value: 1, Set: true}, Keyed[string, weight]{Key: "b", Value: 1, Set: true})
		}
		Expect(Keyed[string, weight]{Key: "a", Set: true}.Covers(Keyed[string, weight]{})).To(BeTrue())
		Expect(Keyed[string, weight]{}.Covers(Keyed[string, weight]{Key: "a", Set: true})).To(BeFalse())
	})
	ginkgo.It("should equal a recount of a random history of many sources, each under its own key", func() {
		r := rand.New(rand.NewPCG(4, 4)) //nolint:gosec // a seeded source makes failures reproducible
		var f Map[string, weight]
		contributed := map[int]Keyed[string, weight]{}
		for range 5000 {
			source := r.IntN(300)
			next := Keyed[string, weight]{}
			if r.IntN(4) != 0 {
				next = Keyed[string, weight]{Key: fmt.Sprint("key-", source), Value: weight(r.IntN(3)), Set: true}
			}
			if prev := contributed[source]; !next.Equal(prev) {
				f = next.Update(f, prev)
			}
			contributed[source] = next
		}
		var recount Map[string, weight]
		for _, c := range contributed {
			recount = c.Update(recount, Keyed[string, weight]{})
		}
		Expect(equalWeights(f, recount)).To(BeTrue())
		Expect(f.Len()).To(Equal(recount.Len()))
	})
})
