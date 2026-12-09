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
