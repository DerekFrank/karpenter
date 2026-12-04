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
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// poolsOf is a NodeClaim's pools label read as a set of keys, split at commas.
func poolsOf(_ types.NamespacedName, e nodeClaimEntry) []string {
	if pools := e.Object.Labels["pools"]; pools != "" {
		return strings.Split(pools, ",")
	}
	return nil
}

// pooledNodeClaim is a NodeClaim of the pools, comma separated, launched with cpu.
func pooledNodeClaim(name, pools string, rv uint64, cpu string) *v1.NodeClaim {
	nc := nodeClaim(name, "", rv, cpu)
	nc.Labels = map[string]string{"pools": pools}
	return nc
}

// recountPools returns each key's usage, recounted from what each source contributes to.
func recountPools(sources map[string][]string, cpus map[string]int64, keys []string) map[string]poolUsage {
	want := map[string]poolUsage{}
	for _, k := range keys {
		for name, pools := range sources {
			if slices.Contains(pools, k) {
				u := want[k]
				u.CPU += cpus[name]
				u.Count++
				want[k] = u
			}
		}
	}
	return want
}

var _ = ginkgo.Describe("Derive keyed by a set", func() {
	ginkgo.It("should dispatch a key in both sets, one only in the old and one only in the new, committed once", func() {
		nodeClaims := newNodeClaims()
		s := NewStore[string, string, dispatchFields, struct{}]()
		Derive(nodeClaims.Reader, s, poolsOf, func(_ types.NamespacedName, e nodeClaimEntry) counted {
			return counted{Name: e.Object.Name, CPU: e.Object.Status.Capacity.Cpu().Value()}
		}, dispatchesField)
		put(nodeClaims, pooledNodeClaim("a", "x,y,x", 1, "2"))
		Expect(fields(s, "x").dispatches).To(Equal(dispatches{Updates: 1, CPU: 2}), "x for a new source named twice, want one Update from zero")
		Expect(fields(s, "y").dispatches).To(Equal(dispatches{Updates: 1, CPU: 2}), "y for a new source, want one Update from zero")

		// Every change of the commit is in the store before the first notification of it.
		var seen []map[string]dispatches
		stop := s.Subscribe(func(Change[string, string, dispatchFields, struct{}]) {
			seen = append(seen, map[string]dispatches{"x": fields(s, "x").dispatches, "y": fields(s, "y").dispatches, "z": fields(s, "z").dispatches})
		})
		put(nodeClaims, pooledNodeClaim("a", "y,z", 2, "4"))
		stop()
		Expect(seen).To(HaveLen(3), "a notification for each of x, y and z")
		for _, fields := range seen {
			Expect(fields).To(Equal(map[string]dispatches{"x": {}, "y": {Updates: 2, CPU: 4}, "z": {Updates: 1, CPU: 4}}),
				"x only in the old set, removed and dropped; y in both, Updated from prev; z only in the new, Updated from zero; all in one commit")
		}
		_, ok := s.Get("x")
		Expect(ok).To(BeFalse(), "x once its only source left it")

		put(nodeClaims, pooledNodeClaim("a", "y,z,w", 3, "4"))
		Expect(fields(s, "y").dispatches).To(Equal(dispatches{Updates: 2, CPU: 4}), "y for an equal contribution in both sets, want no call")
		Expect(fields(s, "w").dispatches).To(Equal(dispatches{Updates: 1, CPU: 4}), "w only in the new set")
		put(nodeClaims, pooledNodeClaim("a", "", 4, "4"))
		Expect(s.List()).To(BeEmpty(), "every key once the set is empty")
	})
	ginkgo.It("should keep the laws over set keys, matching a recount after each change", func() {
		nodeClaims, s := newNodeClaims(), newPools()
		Derive(nodeClaims.Reader, s, poolsOf, usageOf, usageField)
		r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a seeded source makes failures reproducible
		keys := []string{"w", "x", "y", "z"}
		sources, cpus := map[string][]string{}, map[string]int64{}
		for i := range 500 {
			name := fmt.Sprintf("nc-%d", r.IntN(20))
			if r.IntN(10) == 0 {
				remove(nodeClaims, types.NamespacedName{Name: name})
				delete(sources, name)
			} else {
				pools := subsetOf(keys, r)
				cpu := int64(r.IntN(4))
				put(nodeClaims, pooledNodeClaim(name, strings.Join(pools, ","), uint64(i+1), fmt.Sprint(cpu))) //nolint:gosec
				sources[name], cpus[name] = pools, cpu
			}
			want := recountPools(sources, cpus, keys)
			for _, k := range keys {
				e, ok := s.Get(k)
				Expect(ok).To(Equal(want[k].Count > 0), "after step %d, whether %s exists", i, k)
				Expect(e.Derived.poolUsage).To(Equal(want[k]), "after step %d, %s", i, k)
			}
		}
	})
	ginkgo.It("should converge under concurrent changes", func() {
		nodeClaims, s := newNodeClaims(), newPools()
		Derive(nodeClaims.Reader, s, poolsOf, usageOf, usageField)
		keys := []string{"w", "x", "y", "z"}
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(uint64(w), 3)) //nolint:gosec // a seeded source makes failures reproducible
				for i := range 1000 {
					put(nodeClaims, pooledNodeClaim(fmt.Sprintf("nc-%d", i%50), strings.Join(subsetOf(keys, r), ","), uint64(i*4+w+1), "1")) //nolint:gosec
				}
			})
		}
		wg.Wait()
		sources, cpus := map[string][]string{}, map[string]int64{}
		for k, e := range nodeClaims.List() {
			sources[k.Name], cpus[k.Name] = poolsOf(k, e), e.Object.Status.Capacity.Cpu().Value()
		}
		want := recountPools(sources, cpus, keys)
		for _, k := range keys {
			Expect(fields(s, k).poolUsage).To(Equal(want[k]), "%s against a recount of the sources' last sets", k)
		}
	})
	ginkgo.It("should settle a claim at one key of its source's set, release one whose source left its key, and keep one never seen at its key", func() {
		nodeClaims, s := newNodeClaims(), NewStore[string, string, poolFields, struct{}](WithClock(clocktesting.NewFakeClock(time.Now())))
		d := Derive(nodeClaims.Reader, s, poolsOf, usageOf, usageField)
		claims := NewEarmark[heldCPU](d, reserved, func(u usage) bool { return u.CPU > 0 }, time.Minute, nil)
		for _, k := range []string{"x", "y", "z"} {
			claims.Reserve(k, 1, 4, nil, fitsCPU)[0].Bind(key("a"))
		}
		put(nodeClaims, pooledNodeClaim("a", "x,y", 1, "0"))
		Expect(fields(s, "x").Reserved).To(Equal(4), "x's claim, before its source counts it")
		Expect(fields(s, "y").Reserved).To(Equal(4), "y's claim, before its source counts it")
		Expect(fields(s, "z").Reserved).To(Equal(4), "z's claim, whose source isn't seen there")
		Expect(claims.Reserve("x", 1, 1, []types.NamespacedName{key("a")}, func(f poolFields) bool { return f.Count == 0 })).To(HaveLen(1),
			"a replacement at one key of a set, crediting the source it replaces there")

		put(nodeClaims, pooledNodeClaim("a", "x", 2, "2"))
		Expect(fields(s, "x")).To(And(cpuAndCount(2, 1), HaveField("Reserved", 1)), "x, settled by its source counting there")
		Expect(fields(s, "y").Reserved).To(BeZero(), "y, whose source left it")
		Expect(fields(s, "z").Reserved).To(Equal(4), "z, whose source was never seen there")
	})
})

// subsetOf returns a random subset of keys, in order.
func subsetOf(keys []string, r *rand.Rand) []string {
	var subset []string
	for _, k := range keys {
		if r.IntN(2) == 0 {
			subset = append(subset, k)
		}
	}
	return subset
}
