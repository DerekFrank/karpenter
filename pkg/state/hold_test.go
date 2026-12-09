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
	"slices"
	"sync"
	"sync/atomic"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"

	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

const holdLimit = 40

func key(name string) types.NamespacedName { return types.NamespacedName{Name: name} }

// launchUsage is a NodeClaim's usage of a NodePool, which covers what's held for the NodeClaim once it has launched.
type launchUsage struct {
	usage
	launched bool
}

func (u launchUsage) Update(f poolUsage, prev launchUsage) poolUsage {
	return u.usage.Update(f, prev.usage)
}

func (u launchUsage) Equal(o launchUsage) bool { return u == o }

func (u launchUsage) Covers(launchUsage) bool { return u.launched }

func launchUsageOf(_ types.NamespacedName, e nodeClaimEntry) launchUsage {
	cpu := e.Object.Status.Capacity.Cpu().Value()
	return launchUsage{usage: usage{CPU: cpu, Count: 1}, launched: cpu > 0}
}

// cpu holds n CPU and one count for a NodeClaim, whatever it contributes.
func cpu(n int64) func(launchUsage, bool) launchUsage {
	return func(launchUsage, bool) launchUsage { return launchUsage{usage: usage{CPU: n, Count: 1}} }
}

func fitsHold(_ string, e Entry[string, poolFields]) bool {
	return e.Derived.CPU <= holdLimit
}

// newHolds returns a store of NodeClaims, and a Derive of their launch usage onto a store of NodePools on clk, keyed by
// their NodePool label, which counts each expired hold in expired.
func newHolds(clk *clocktesting.FakeClock, expired *atomic.Int32) (*nodeClaimStore, *pools, *Derivation[types.NamespacedName, string, string, poolFields, launchUsage]) {
	nodeClaims, s := newNodeClaims(), NewStore[string, string, poolFields](WithClock(clk))
	return nodeClaims, s, DeriveFrom(EntryTile(nodeClaims.Reader), s, poolOf, launchUsageOf, usageField, OnExpire(func() { expired.Add(1) }))
}

var _ = ginkgo.Describe("Hold", func() {
	var clk *clocktesting.FakeClock
	var expired atomic.Int32
	var nodeClaims *nodeClaimStore
	var s *pools
	var d *Derivation[types.NamespacedName, string, string, poolFields, launchUsage]
	ginkgo.BeforeEach(func() {
		clk = clocktesting.NewFakeClock(time.Now())
		expired.Store(0)
		nodeClaims, s, d = newHolds(clk, &expired)
	})
	reserve := func(source string, n int64, replacing ...types.NamespacedName) (*Hold, bool) {
		hold, _, ok := d.Reserve(key(source), []string{"x"}, cpu(n), time.Minute, replacing, fitsHold)
		return hold, ok
	}

	ginkgo.It("should keep the contribution laws for launch usage", func() {
		statetest.ExpectContribution(ginkgo.GinkgoT(), poolUsage{CPU: 3, Count: 1},
			launchUsage{usage: usage{CPU: 2, Count: 1}, launched: true}, launchUsage{usage: usage{Count: 1}})
	})
	ginkgo.It("should admit up to the limit, counting what's held, and say which key refused", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "16"))
		for i := range 6 {
			_, ok := reserve(fmt.Sprint("h", i), 4)
			Expect(ok).To(BeTrue(), "hold %d of 4 against 24 free", i)
		}
		hold, refused, ok := d.Reserve(key("h6"), []string{"x"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeFalse(), "held at the limit")
		Expect(hold).To(BeNil())
		Expect(refused).To(Equal("x"))
		Expect(fields(s, "x")).To(cpuAndCount(40, 7))
	})
	ginkgo.It("should hold all of a set of keys or none", func() {
		nodeClaims, s = newNodeClaims(), NewStore[string, string, poolFields](WithClock(clk))
		d = DeriveFrom(EntryTile(nodeClaims.Reader), s, poolsOf, launchUsageOf, usageField)
		put(nodeClaims, pooledNodeClaim("a", "y", 1, "38"))
		_, refused, ok := d.Reserve(key("h"), []string{"x", "y"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeFalse())
		Expect(refused).To(Equal("y"))
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "held at x though y refused")
		Expect(fields(s, "y")).To(cpuAndCount(38, 1))

		_, _, ok = d.Reserve(key("h"), []string{"x", "y", "x"}, cpu(2), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(2, 1))
		Expect(fields(s, "y")).To(cpuAndCount(40, 2))
		// The NodeClaim launches counted at y alone: the field moves off x and onto y's real contribution at once.
		put(nodeClaims, pooledNodeClaim("h", "y", 1, "1"))
		Expect(fields(s, "x")).To(cpuAndCount(0, 0))
		Expect(fields(s, "y")).To(cpuAndCount(39, 2))
	})
	ginkgo.It("should move the field from the hold to the real record that covers it in one commit", func() {
		var mu sync.Mutex
		var seen []poolUsage
		s.subscribe(func(c Change[string, string, poolFields]) {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, c.New.Derived.poolUsage)
		})
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		// Created, not launched: the real record doesn't cover the hold, which stays counted however it changes.
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "before launch")
		put(nodeClaims, nodeClaim("a", "x", 2, "0"))
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "after an update before launch")
		put(nodeClaims, nodeClaim("a", "x", 3, "2"))
		Expect(fields(s, "x")).To(cpuAndCount(2, 1), "after launch")
		mu.Lock()
		defer mu.Unlock()
		Expect(seen).To(Equal([]poolUsage{{CPU: 4, Count: 1}, {CPU: 2, Count: 1}}), "the field counted the NodeClaim twice or not at all")
	})
	ginkgo.It("should count the real record once a covered hold ends, and stop counting it when it goes", func() {
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		put(nodeClaims, nodeClaim("a", "x", 1, "2"))
		put(nodeClaims, nodeClaim("a", "x", 2, "3"))
		Expect(fields(s, "x")).To(cpuAndCount(3, 1), "after the real record changed")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(fields(s, "x")).To(cpuAndCount(0, 0))
		clk.Step(time.Hour)
		Expect(expired.Load()).To(BeZero(), "a covered hold expired")
	})
	ginkgo.It("should hold for the first object that appears for a source that doesn't exist yet, and end once it goes", func() {
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "the hold ended once its object appeared")
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "the hold outlived its object")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the hold ended")

		_, ok = reserve("b", 4)
		Expect(ok).To(BeTrue())
		put(nodeClaims, nodeClaim("b", "x", 1, "0"))
		replaced := nodeClaim("b", "x", 2, "0")
		replaced.UID = "b-2"
		put(nodeClaims, replaced)
		Expect(fields(s, "x")).To(cpuAndCount(0, 1), "the hold outlived the object it bound to, replaced by another UID")
	})
	ginkgo.It("should end a hold for a source that exists once another UID replaces it, or it goes", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		put(nodeClaims, nodeClaim("a", "x", 2, "0"))
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "the hold ended with an update of its object")
		replaced := nodeClaim("a", "x", 3, "0")
		replaced.UID = "a-2"
		put(nodeClaims, replaced)
		Expect(fields(s, "x")).To(cpuAndCount(0, 1), "the hold outlived its object, replaced by another UID")

		put(nodeClaims, nodeClaim("b", "x", 1, "0"))
		_, ok = reserve("b", 4)
		Expect(ok).To(BeTrue())
		remove(nodeClaims, types.NamespacedName{Name: "b"})
		Expect(fields(s, "x")).To(cpuAndCount(0, 1), "the hold outlived its object")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the holds ended")
	})
	ginkgo.It("should end a hold on a target entry once its object goes, and the hold once it holds no key", func() {
		s.Feed("x", "pool-x")
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		s.Feed("x", "")
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "the hold outlived its target")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the hold ended")

		nodeClaims, s = newNodeClaims(), NewStore[string, string, poolFields](WithClock(clk))
		d = DeriveFrom(EntryTile(nodeClaims.Reader), s, poolsOf, launchUsageOf, usageField)
		s.Feed("x", "pool-x")
		s.Feed("y", "pool-y")
		hold, _, ok := d.Reserve(key("h"), []string{"x", "y"}, cpu(4), time.Minute, nil, fitsHold)
		Expect(ok).To(BeTrue())
		s.Feed("x", "")
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "held on a target that went")
		Expect(fields(s, "y")).To(cpuAndCount(4, 1), "ended the hold on a target that stayed")
		hold.Release()
		Expect(fields(s, "y")).To(cpuAndCount(0, 0))
	})
	ginkgo.It("should release once, back to the real record", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		hold, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(4, 1))
		hold.Release()
		Expect(fields(s, "x")).To(cpuAndCount(0, 1), "after Release")
		hold.Release()
		Expect(fields(s, "x")).To(cpuAndCount(0, 1), "after a second Release")
		(&Hold{}).Release()
		(*Hold)(nil).Release()
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once no hold can expire")
	})
	ginkgo.It("should release a source's hold by the source, whichever Reserve made it, back to the real record", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		first, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		_, ok = reserve("a", 6)
		Expect(ok).To(BeTrue())
		_, ok = reserve("b", 2)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(8, 2))
		d.Release(key("a"))
		Expect(fields(s, "x")).To(cpuAndCount(2, 2), "released the hold that replaced the first, and kept another source's")
		d.Release(key("a"))
		d.Release(key("never-held"))
		first.Release()
		Expect(fields(s, "x")).To(cpuAndCount(2, 2), "a Release of a source that holds nothing moved the field")
		d.Release(key("b"))
		Expect(fields(s, "x")).To(cpuAndCount(0, 1))
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once no hold can expire")
	})
	ginkgo.Context("Set", func() {
		held := func(n int64) launchUsage { return launchUsage{usage: usage{CPU: n, Count: 1}} }
		ginkgo.It("should set all of a set of keys or none", func() {
			nodeClaims, s = newNodeClaims(), NewStore[string, string, poolFields](WithClock(clk))
			d = DeriveFrom(EntryTile(nodeClaims.Reader), s, poolsOf, launchUsageOf, usageField)
			put(nodeClaims, pooledNodeClaim("a", "y", 1, "38"))
			refused, ok := d.Set(key("h"), []string{"x", "y"}, held(4), time.Minute, fitsHold)
			Expect(ok).To(BeFalse())
			Expect(refused).To(Equal("y"))
			Expect(fields(s, "x")).To(cpuAndCount(0, 0), "set x though y refused")
			Expect(fields(s, "y")).To(cpuAndCount(38, 1))

			_, ok = d.Set(key("h"), []string{"x", "y"}, held(2), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			Expect(fields(s, "x")).To(cpuAndCount(2, 1))
			Expect(fields(s, "y")).To(cpuAndCount(40, 2))
		})
		ginkgo.It("should end with the source object it was Set for, never passing to one that appears or replaces it", func() {
			_, ok := d.Set(key("a"), []string{"x"}, held(5), 0, fitsHold)
			Expect(ok).To(BeTrue())
			put(nodeClaims, nodeClaim("a", "x", 1, "0"))
			Expect(fields(s, "x")).To(cpuAndCount(0, 1), "what was Set for a source that didn't exist passed to the object that appeared")

			_, ok = d.Set(key("a"), []string{"x"}, held(5), 0, fitsHold)
			Expect(ok).To(BeTrue())
			put(nodeClaims, nodeClaim("a", "x", 2, "0"))
			Expect(fields(s, "x")).To(cpuAndCount(5, 1), "an update of its object ended what was Set")
			replaced := nodeClaim("a", "x", 3, "0")
			replaced.UID = "a-2"
			put(nodeClaims, replaced)
			Expect(fields(s, "x")).To(cpuAndCount(0, 1), "what was Set outlived its object, recreated under another UID")

			_, ok = d.Set(key("a"), []string{"x"}, held(5), 0, fitsHold)
			Expect(ok).To(BeTrue())
			remove(nodeClaims, types.NamespacedName{Name: "a"})
			Expect(fields(s, "x")).To(cpuAndCount(0, 0), "what was Set outlived its object")
			put(nodeClaims, replaced)
			Expect(fields(s, "x")).To(cpuAndCount(0, 1), "what was Set came back with an object recreated under its key")
		})
		ginkgo.It("should refuse what admit refuses, holding nothing and keeping what the source held", func() {
			_, ok := d.Set(key("h"), []string{"x"}, held(10), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			var seen Entry[string, poolFields]
			refused, ok := d.Set(key("h"), []string{"x"}, held(30), time.Minute, func(_ string, e Entry[string, poolFields]) bool {
				seen = e
				return false
			})
			Expect(ok).To(BeFalse())
			Expect(refused).To(Equal("x"))
			Expect(seen.Derived).To(cpuAndCount(30, 1), "admit saw the value in place of what the source held")
			Expect(fields(s, "x")).To(cpuAndCount(10, 1), "a refused Set changed what the source held")
		})
		ginkgo.It("should expire at its TTL, notifying the target's subscribers", func() {
			counted := make(chan int64, 10)
			s.subscribe(func(c Change[string, string, poolFields]) { counted <- c.New.Derived.CPU })
			_, ok := d.Set(key("h"), []string{"x"}, held(5), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			Expect(counted).To(Receive(Equal(int64(5))))
			clk.Step(time.Minute - time.Nanosecond)
			Expect(fields(s, "x")).To(cpuAndCount(5, 1), "expired before its TTL")
			clk.Step(time.Nanosecond)
			Expect(counted).To(Receive(Equal(int64(0))), "subscribers told of the expiry")
			Expect(fields(s, "x")).To(cpuAndCount(0, 0))
			Expect(expired.Load()).To(Equal(int32(1)))
		})
		ginkgo.It("should end on Release of its source, and never expire without a positive TTL", func() {
			_, ok := d.Set(key("h"), []string{"x"}, held(5), 0, fitsHold)
			Expect(ok).To(BeTrue())
			Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer for a Set that never expires")
			clk.Step(24 * time.Hour)
			Expect(fields(s, "x")).To(cpuAndCount(5, 1))
			d.Release(key("h"))
			Expect(fields(s, "x")).To(cpuAndCount(0, 0))
		})
		ginkgo.It("should replace what the source held, and only extend the TTL of an equal value, notifying nothing", func() {
			var notified atomic.Int32
			s.subscribe(func(Change[string, string, poolFields]) { notified.Add(1) })
			_, ok := d.Set(key("h"), []string{"x"}, held(5), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			_, ok = d.Set(key("h"), []string{"x"}, held(7), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			Expect(fields(s, "x")).To(cpuAndCount(7, 1), "a re-Set counted with what it replaced")
			Expect(notified.Load()).To(Equal(int32(2)))

			clk.Step(30 * time.Second)
			_, ok = d.Set(key("h"), []string{"x"}, held(7), time.Minute, fitsHold)
			Expect(ok).To(BeTrue())
			Expect(notified.Load()).To(Equal(int32(2)), "a re-Set of an equal value notified")
			Eventually(clk.HasWaiters).Should(BeTrue())
			clk.Step(time.Minute - time.Nanosecond)
			Expect(fields(s, "x")).To(cpuAndCount(7, 1), "expired at the TTL the equal re-Set replaced")
			clk.Step(time.Nanosecond)
			Expect(fields(s, "x")).To(cpuAndCount(0, 0), "outlived the TTL the equal re-Set extended it to")
		})
	})
	ginkgo.It("should expire at its TTL without a read, count the expiry, and notify the target's subscribers", func() {
		counted := make(chan int64, 10)
		s.subscribe(func(c Change[string, string, poolFields]) { counted <- c.New.Derived.CPU })
		// One for a NodeClaim that never appears, and one for a NodeClaim that's created and never launches.
		_, ok := reserve("never-created", 20)
		Expect(ok).To(BeTrue())
		Expect(counted).To(Receive(Equal(int64(20))))
		clk.Step(time.Second)
		_, ok = reserve("unlaunched", 20)
		Expect(ok).To(BeTrue())
		Expect(counted).To(Receive(Equal(int64(40))))
		put(nodeClaims, nodeClaim("unlaunched", "x", 1, "0"))
		_, ok = reserve("over", 1)
		Expect(ok).To(BeFalse(), "held at the limit")

		clk.Step(time.Minute - time.Second - time.Nanosecond)
		Expect(fields(s, "x").CPU).To(Equal(int64(40)), "expired before its TTL")
		clk.Step(time.Nanosecond)
		Expect(counted).To(Receive(Equal(int64(20))), "subscribers told of the expiry")
		Expect(fields(s, "x")).To(cpuAndCount(20, 1))
		// The timer re-arms at the next deadline on a goroutine once it fired, and a step before it waits fires nothing.
		Eventually(clk.HasWaiters).Should(BeTrue(), "re-armed the timer for the next hold")
		clk.Step(time.Second)
		Eventually(func() poolFields { return fields(s, "x") }).Should(cpuAndCount(0, 1), "the real record after the hold over it expired")
		Expect(expired.Load()).To(Equal(int32(2)))
		Eventually(clk.HasWaiters).Should(BeFalse(), "kept a timer once no hold can expire")
	})
	ginkgo.It("should replace a source's own hold, all or none", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "16"))
		first, ok := reserve("h", 4)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(20, 2))
		second, ok := reserve("h", 10)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(26, 2), "the second hold counted with the first")
		_, ok = reserve("h", 30)
		Expect(ok).To(BeFalse(), "replaced a hold with one over the limit")
		Expect(fields(s, "x")).To(cpuAndCount(26, 2), "a refused replacement changed the hold")
		_, ok = reserve("h", 24)
		Expect(ok).To(BeTrue(), "refused a replacement within the limit with the hold it replaces taken out")
		first.Release()
		second.Release()
		Expect(fields(s, "x")).To(cpuAndCount(40, 2), "a replaced hold's Release ended the hold that replaced it")
		clk.Step(time.Minute)
		Expect(fields(s, "x")).To(cpuAndCount(16, 1))
		Expect(expired.Load()).To(Equal(int32(1)), "replaced holds expired")
	})
	ginkgo.It("should hold nothing for a source already counted, and end a hold it had", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "16"))
		var real launchUsage
		var exists bool
		hold, _, ok := d.Reserve(key("a"), []string{"x"}, func(r launchUsage, e bool) launchUsage {
			real, exists = r, e
			return r
		}, time.Minute, nil, func(string, Entry[string, poolFields]) bool { return false })
		Expect(ok).To(BeTrue(), "refused a source counted already")
		Expect(exists).To(BeTrue())
		Expect(real).To(Equal(launchUsage{usage: usage{CPU: 16, Count: 1}, launched: true}))
		Expect(hold).ToNot(BeNil())
		hold.Release()
		Expect(fields(s, "x")).To(cpuAndCount(16, 1))
		Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer for a source counted already")

		put(nodeClaims, nodeClaim("b", "x", 1, "0"))
		_, ok = reserve("b", 4)
		Expect(ok).To(BeTrue())
		put(nodeClaims, nodeClaim("b", "x", 2, "2"))
		Expect(fields(s, "x")).To(cpuAndCount(18, 2))
		_, ok = reserve("b", 2)
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x")).To(cpuAndCount(18, 2), "held over a covered source")
	})
	ginkgo.It("should admit against what the sources it replaces count, once each", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "30"))
		put(nodeClaims, nodeClaim("b", "y", 1, "10"))
		_, ok := reserve("h", 20)
		Expect(ok).To(BeFalse(), "held 20 against 30 of 40 counted")
		// b counts toward another key, and a named twice is credited once.
		_, ok = reserve("h", 40, key("a"), key("a"), key("b"))
		Expect(ok).To(BeTrue())
		_, ok = reserve("i", 1, key("a"), key("a"))
		Expect(ok).To(BeFalse(), "held over the limit")
		Expect(fields(s, "x")).To(cpuAndCount(70, 2), "the credit changed the fields")
	})
	ginkgo.It("should end every hold and grant nothing once the Derivation is removed", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "0"))
		_, ok := reserve("b", 4)
		Expect(ok).To(BeTrue())
		_, ok = reserve("a", 8)
		Expect(ok).To(BeTrue())
		d.Remove()
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "fields once the Derivation is removed")
		_, exists := s.Get("x")
		Expect(exists).To(BeFalse(), "x is held once nothing contributes")
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the Derivation is removed")
		_, ok = reserve("c", 4)
		Expect(ok).To(BeFalse(), "held against a removed Derivation")
		put(nodeClaims, nodeClaim("b", "x", 1, "4"))
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "a removed Derivation counted a new source")
	})
	ginkgo.It("should never expire a hold once the Derivation stops", func() {
		_, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		d.stop()
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once the Derivation stopped")
		_, ok = reserve("b", 4)
		Expect(ok).To(BeTrue())
		Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer after the Derivation stopped")
		clk.Step(time.Hour)
		Expect(fields(s, "x")).To(cpuAndCount(8, 2))
		Expect(expired.Load()).To(BeZero())
	})
	ginkgo.It("should never expire a hold reserved without a positive TTL, which only its real record or Release ends", func() {
		for _, ttl := range []time.Duration{0, -time.Minute} {
			_, _, ok := d.Reserve(key(fmt.Sprint("covered", ttl)), []string{"x"}, cpu(4), ttl, nil, fitsHold)
			Expect(ok).To(BeTrue())
		}
		released, _, ok := d.Reserve(key("released"), []string{"x"}, cpu(4), 0, nil, fitsHold)
		Expect(ok).To(BeTrue())
		Expect(clk.HasWaiters()).To(BeFalse(), "armed a timer for a hold that never expires")
		clk.Step(24 * time.Hour)
		Expect(fields(s, "x")).To(cpuAndCount(12, 3), "a hold that never expires expired")
		Expect(expired.Load()).To(BeZero())

		put(nodeClaims, nodeClaim("covered0s", "x", 1, "1"))
		put(nodeClaims, nodeClaim("covered-1m0s", "x", 1, "1"))
		Expect(fields(s, "x")).To(cpuAndCount(6, 3), "after the real records covered their holds")
		released.Release()
		Expect(fields(s, "x")).To(cpuAndCount(2, 2), "after Release")
	})
	ginkgo.It("should only move the expiry of a hold reserved again as it is, writing and notifying nothing", func() {
		first, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		var notified atomic.Int32
		s.subscribe(func(Change[string, string, poolFields]) { notified.Add(1) })
		clk.Step(50 * time.Second)
		again, ok := reserve("a", 4)
		Expect(ok).To(BeTrue())
		Expect(notified.Load()).To(BeZero(), "notified of a hold reserved again as it is")
		Expect(fields(s, "x")).To(cpuAndCount(4, 1))
		Expect(clk.Waiters()).To(Equal(1), "armed a timer per Reserve")

		first.Release()
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "released by the hold it replaced")
		clk.Step(20 * time.Second)
		Expect(fields(s, "x")).To(cpuAndCount(4, 1), "expired at the first Reserve's TTL")
		Eventually(clk.HasWaiters).Should(BeTrue())
		clk.Step(40 * time.Second)
		Eventually(func() poolFields { return fields(s, "x") }).Should(cpuAndCount(0, 0), "outlived the second Reserve's TTL")
		Expect(expired.Load()).To(Equal(int32(1)))
		again.Release()
		Expect(notified.Load()).To(Equal(int32(1)), "notified of anything but the expiry")
	})
	ginkgo.It("should arm one timer at the earliest expiry", func() {
		first, _ := reserve("a", 1)
		clk.Step(time.Second)
		second, _ := reserve("b", 1)
		Expect(clk.Waiters()).To(Equal(1), "armed a timer per hold")
		first.Release()
		Expect(clk.HasWaiters()).To(BeTrue(), "stopped the timer while a hold can expire")
		second.Release()
		Expect(clk.HasWaiters()).To(BeFalse(), "kept a timer once no hold can expire")
	})
	ginkgo.It("should hold each of several sources in turn under one lock until one is refused", func() {
		put(nodeClaims, nodeClaim("a", "x", 1, "16"))
		var seen []int64
		holds := d.ReserveEach(slices.Values([]types.NamespacedName{key("h0"), key("h1"), key("h2"), key("h3")}), []string{"x"}, cpu(10), time.Minute, nil,
			func(k string, e Entry[string, poolFields]) bool {
				seen = append(seen, e.Derived.CPU)
				return fitsHold(k, e)
			})
		Expect(holds).To(HaveLen(2))
		Expect(seen).To(Equal([]int64{26, 36, 46}), "admit didn't see the holds granted before it")
		Expect(fields(s, "x")).To(cpuAndCount(36, 3))
	})
	// Reservers race without serializing, each creating its NodeClaim and launching it after it holds, and what's
	// counted never exceeds the limit: a hold counts the NodeClaim until its real record covers it, never both.
	ginkgo.It("should never exceed the limit under concurrency", func() {
		var mu sync.Mutex
		var violations []string
		s.subscribe(func(c Change[string, string, poolFields]) {
			if f := c.New.Derived; f.CPU > holdLimit {
				mu.Lock()
				defer mu.Unlock()
				violations = append(violations, fmt.Sprintf("%d counted, over %d", f.CPU, holdLimit))
			}
		})
		var wg sync.WaitGroup
		for w := range 32 {
			wg.Go(func() {
				for i := range 100 {
					name := fmt.Sprintf("%d-%d", w, i)
					hold, ok := reserve(name, 4)
					if !ok {
						continue
					}
					if i%5 == 0 {
						hold.Release()
						continue
					}
					put(nodeClaims, nodeClaim(name, "x", 1, "0"))
					put(nodeClaims, nodeClaim(name, "x", 2, "3"))
					remove(nodeClaims, types.NamespacedName{Name: name})
				}
			})
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		Expect(violations).To(BeEmpty())
		Expect(fields(s, "x")).To(cpuAndCount(0, 0), "fields after every NodeClaim went away")
		Expect(clk.HasWaiters()).To(BeFalse(), "a hold outlived its NodeClaim")
	})
})
