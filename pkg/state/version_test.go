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
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
)

var (
	usageVersion    = FieldOf(usageField)
	reservedVersion = FieldOf(func(f *poolFields) *int { return &f.Reserved })
)

// versionOf returns the version of f in key's entry of s.
func versionOf[F any](s *pools, key string, f Field[poolFields, F]) uint64 {
	e, _ := s.Get(key)
	return VersionOf(e, f)
}

var _ = ginkgo.Describe("Field versions", func() {
	ginkgo.It("should move a field's version when a commit changes its value, and not for an Equal one", func() {
		nodeClaims, s, _ := newStores()
		Expect(versionOf(s, "x", usageVersion)).To(BeZero(), "a field no commit has changed")
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		first := versionOf(s, "x", usageVersion)
		Expect(first).NotTo(BeZero(), "once a contribution changes the field")

		put(nodeClaims, nodeClaim("a", "x", 2, "1"))
		Expect(versionOf(s, "x", usageVersion)).To(Equal(first), "a new object whose contribution is Equal writes nothing")

		put(nodeClaims, nodeClaim("a", "x", 3, "2"))
		second := versionOf(s, "x", usageVersion)
		Expect(second).To(BeNumerically(">", first), "a changed value")

		e, _ := s.Get("x")
		Expect(Versioned[poolUsage]{Version: VersionOf(e, usageVersion), Value: e.Derived.poolUsage}).
			To(Equal(Versioned[poolUsage]{Version: second, Value: poolUsage{CPU: 2, Count: 1}}))
	})
	ginkgo.It("should keep a field's version across writes of the entry's object and its other fields", func() {
		nodeClaims, s, _ := newStores()
		reserved := HeldField(s, func(f *poolFields) *int { return &f.Reserved })
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		usageAt := versionOf(s, "x", usageVersion)

		s.Feed("x", "pool x")
		Expect(versionOf(s, "x", usageVersion)).To(Equal(usageAt), "after a feed of the entry's object")

		_, ok := reserved.Set("x", []string{"x"}, Value[int]{V: 3}, 0, func(string, Entry[string, poolFields]) bool { return true })
		Expect(ok).To(BeTrue())
		reservedAt := versionOf(s, "x", reservedVersion)
		Expect(reservedAt).To(BeNumerically(">", usageAt), "the field Set wrote")
		Expect(versionOf(s, "x", usageVersion)).To(Equal(usageAt), "after a Set of another field")
		e, _ := s.Get("x")
		Expect(reserved.Version(e)).To(Equal(reservedAt), "the Derivation's Version is its field's")

		_, ok = reserved.Set("x", []string{"x"}, Value[int]{V: 3}, 0, func(string, Entry[string, poolFields]) bool { return true })
		Expect(ok).To(BeTrue())
		Expect(versionOf(s, "x", reservedVersion)).To(Equal(reservedAt), "a Set of an Equal value")

		put(nodeClaims, nodeClaim("a", "x", 2, "2"))
		Expect(versionOf(s, "x", reservedVersion)).To(Equal(reservedAt), "after a Derive's commit to another field")
		reserved.Release("x")
		Expect(versionOf(s, "x", reservedVersion)).To(BeNumerically(">", reservedAt), "a Release that changes the field")
	})
	ginkgo.It("should never repeat a field's version once its entry goes and comes back", func() {
		nodeClaims, s, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		before := versionOf(s, "x", usageVersion)
		remove(nodeClaims, types.NamespacedName{Name: "a"})
		_, ok := s.Get("x")
		Expect(ok).To(BeFalse())
		put(nodeClaims, nodeClaim("a", "x", 2, "1"))
		Expect(versionOf(s, "x", usageVersion)).To(BeNumerically(">", before))
	})
	ginkgo.It("should compare entries, as EntryTile does, by their object's and their fields' versions", func() {
		nodeClaims, s, _ := newStores()
		s.Feed("x", "pool x")
		before, _ := s.Get("x")
		again, _ := s.Get("x")
		Expect(before.Equal(again)).To(BeTrue(), "two reads of one entry")

		s.Feed("x", "pool x, renamed")
		renamed, _ := s.Get("x")
		Expect(renamed.Equal(before)).To(BeFalse(), "a new object")

		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		counted, _ := s.Get("x")
		Expect(counted.Equal(renamed)).To(BeFalse(), "a changed field")

		put(nodeClaims, nodeClaim("a", "x", 2, "1"))
		s.s.touch("x")
		touched, _ := s.Get("x")
		Expect(touched.Equal(counted)).To(BeTrue(), "after an Equal contribution and a touch, which change no version")
	})
	ginkgo.It("should read a field and its version through a handle at the field's slot", func() {
		nodeClaims, s, _ := newStores()
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		usage := FieldAt(usageVersion.Slot(), "poolUsage", usageField)
		Expect(usage.Name()).To(Equal("poolUsage"))
		e, _ := s.Get("x")
		Expect(usage.Get(&e.Derived)).To(Equal(poolUsage{CPU: 1, Count: 1}))
		Expect(VersionedOf(usage, e)).To(Equal(Versioned[poolUsage]{Version: VersionOf(e, usageVersion), Value: e.Derived.poolUsage}))
		Expect(func() { FieldAt(usageVersion.Slot()+1, "poolUsage", usageField) }).To(Panic(), "a field at another slot")
		Expect(func() { FieldAt(usageVersion.Slot(), "Reserved", func(f *poolFields) *int { return &f.Reserved }) }).
			To(Panic(), "a slot of another field")
	})
	ginkgo.It("should give one field one slot, however many funcs name it, and each field of a type its own", func() {
		Expect(FieldOf(func(f *poolFields) *int { return &f.Reserved }).Slot()).To(Equal(reservedVersion.Slot()))
		Expect(FieldOf(func(f *poolFields) *int { return &f.Count }).slot).NotTo(Equal(reservedVersion.slot))
		Expect(FieldOf(func(f *poolFields) *int { return &f.Count }).slot).NotTo(Equal(usageVersion.slot),
			"a field within a struct field is a field of its own")
	})
})

func TestVersionOfAllocatesNothing(t *testing.T) {
	nodeClaims, s, _ := newStores()
	put(nodeClaims, nodeClaim("a", "x", 1, "1"))
	e, _ := s.Get("x")
	var v Versioned[poolUsage]
	if n := testing.AllocsPerRun(100, func() {
		v = Versioned[poolUsage]{Version: VersionOf(e, usageVersion), Value: e.Derived.poolUsage}
	}); n != 0 {
		t.Fatalf("a read of a versioned field allocates %v times", n)
	}
	if v.Version == 0 {
		t.Fatal("the field's version is 0 after a commit changed it")
	}
}

var _ = ginkgo.Describe("SetAt", func() {
	admitAll := func(string, Entry[string, poolFields]) bool { return true }
	ginkgo.It("should set at the version the caller read, and reject a write whose field moved since with a Conflict", func() {
		s := newPools()
		reserved := HeldField(s, func(f *poolFields) *int { return &f.Reserved })
		s.Feed("x", "pool x")
		e, _ := s.Get("x")
		read := reserved.Version(e)
		_, ok, err := reserved.SetAt(read, "x", []string{"x"}, Value[int]{V: 1}, 0, admitAll)
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x").Reserved).To(Equal(1))

		// A second write from the same read lost the race: it's rejected, and holds nothing.
		_, ok, err = reserved.SetAt(read, "x", []string{"x"}, Value[int]{V: 2}, 0, admitAll)
		var conflict *Conflict
		Expect(errors.As(err, &conflict)).To(BeTrue(), "want a Conflict, got %v", err)
		Expect(conflict.Read).To(Equal(read))
		Expect(conflict.Current).To(Equal(versionOf(s, "x", reservedVersion)))
		Expect(ok).To(BeFalse())
		Expect(fields(s, "x").Reserved).To(Equal(1), "a rejected write holds nothing")

		// Reread, it applies.
		e, _ = s.Get("x")
		_, ok, err = reserved.SetAt(reserved.Version(e), "x", []string{"x"}, Value[int]{V: 2}, 0, admitAll)
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(fields(s, "x").Reserved).To(Equal(2))
	})
	ginkgo.It("should not conflict on a write of the entry's object or its other fields since the read", func() {
		nodeClaims, s, _ := newStores()
		reserved := HeldField(s, func(f *poolFields) *int { return &f.Reserved })
		s.Feed("x", "pool x")
		e, _ := s.Get("x")
		put(nodeClaims, nodeClaim("a", "x", 1, "1"))
		s.Feed("x", "pool x, renamed")
		_, ok, err := reserved.SetAt(reserved.Version(e), "x", []string{"x"}, Value[int]{V: 1}, 0, admitAll)
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
	})
	ginkgo.It("should return the key that refused, and no Conflict, for a write its admit refuses", func() {
		s := newPools()
		reserved := HeldField(s, func(f *poolFields) *int { return &f.Reserved })
		refused, ok, err := reserved.SetAt(0, "x", []string{"x"}, Value[int]{V: 1}, 0, func(string, Entry[string, poolFields]) bool { return false })
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeFalse())
		Expect(refused).To(Equal("x"))
	})
	ginkgo.It("should let exactly one of concurrent writers from one read apply", func() {
		s := newPools()
		reserved := HeldField(s, func(f *poolFields) *int { return &f.Reserved })
		s.Feed("x", "pool x")
		for round := range 100 {
			e, _ := s.Get("x")
			read := reserved.Version(e)
			var applied atomic.Int32
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Go(func() {
					if _, ok, err := reserved.SetAt(read, "x", []string{"x"}, Value[int]{V: round*8 + w + 1}, 0, admitAll); ok && err == nil {
						applied.Add(1)
					}
				})
			}
			wg.Wait()
			Expect(applied.Load()).To(Equal(int32(1)), "round %d", round)
		}
	})
})
