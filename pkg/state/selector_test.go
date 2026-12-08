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
	"strings"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// selecting is a source that selects targets: Selectors, ORed label selectors, or Name, a name of a Tiered or a
// Containing selector, and the CPU it contributes to each.
type selecting struct {
	Selectors []string
	Name      string
	CPU       int64
	Launched  bool
}

type (
	selectingStore = Store[string, selecting, struct{}, struct{}]
	targetStore    = Store[string, *corev1.Node, poolFields, struct{}]
	targetEntry    = Entry[*corev1.Node, poolFields, struct{}]
)

// target is a Node named name, at rv, of labels "k=v,k=v".
func target(name string, rv int, labelText string) *corev1.Node {
	l := map[string]string{}
	if labelText != "" {
		for kv := range strings.SplitSeq(labelText, ",") {
			k, v, _ := strings.Cut(kv, "=")
			l[k] = v
		}
	}
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), ResourceVersion: fmt.Sprint(rv), Labels: l}}
}

func targetLabels(_ string, e targetEntry) map[string]string { return e.Object.Labels }

func parsed(texts []string) []labels.Selector {
	selectors := make([]labels.Selector, 0, len(texts))
	for _, t := range texts {
		s, err := labels.Parse(t)
		if err != nil {
			panic(err)
		}
		selectors = append(selectors, s)
	}
	return selectors
}

// labelSelected returns a source's label selector over idx's store.
func labelSelected(idx *LabelIndex[string, *corev1.Node, poolFields, struct{}]) func(string, Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
	return func(_ string, e Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
		return MatchingLabels(idx, Unfiltered[string, *corev1.Node, poolFields, struct{}]{}, parsed(e.Object.Selectors)...)
	}
}

func selectingUsage(_ string, e Entry[selecting, struct{}, struct{}]) launchUsage {
	return launchUsage{usage: usage{CPU: e.Object.CPU, Count: 1}, launched: e.Object.Launched}
}

func newSelected() (*selectingStore, *targetStore, *LabelIndex[string, *corev1.Node, poolFields, struct{}]) {
	targets := objectStore[string, *corev1.Node, poolFields, struct{}]()
	return NewStore[string, selecting, struct{}, struct{}](), targets, NewLabelIndex(targets, targetLabels)
}

// usageAt returns the usage target holds, or the zero usage for none.
func usageAt(s *targetStore, name string) poolUsage { return fields(s, name).poolUsage }

var _ = ginkgo.Describe("GenericSelector", func() {
	ginkgo.It("should contribute to a target created after the selector, in the target's own write", func() {
		sources, targets, idx := newSelected()
		Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		sources.Feed("ds", selecting{Selectors: []string{"zone=a"}, CPU: 2})
		put(targets, target("n1", 1, "zone=a"))
		Expect(usageAt(targets, "n1")).To(Equal(poolUsage{CPU: 2, Count: 1}))

		var seen []poolUsage
		stop := targets.Subscribe(func(c Change[string, *corev1.Node, poolFields, struct{}]) {
			if c.Key == "n2" && c.Exists {
				seen = append(seen, c.New.Derived.poolUsage)
			}
		})
		put(targets, target("n2", 1, "zone=a"))
		stop()
		Expect(usageAt(targets, "n2")).To(Equal(poolUsage{CPU: 2, Count: 1}), "a new target the selector matches")
		Expect(seen).To(Equal([]poolUsage{{CPU: 2, Count: 1}}), "one change, with the contribution, in the commit of the target's own write")
		put(targets, target("n3", 1, "zone=b"))
		Expect(usageAt(targets, "n3")).To(Equal(poolUsage{}), "a new target the selector doesn't match")
	})
	ginkgo.It("should flip a target's membership both ways as it relabels", func() {
		sources, targets, idx := newSelected()
		Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		sources.Feed("in", selecting{Selectors: []string{"zone in (a,b)"}, CPU: 1})
		sources.Feed("notin", selecting{Selectors: []string{"zone notin (a)"}, CPU: 10})
		sources.Feed("absent", selecting{Selectors: []string{"!gpu"}, CPU: 100})
		sources.Feed("or", selecting{Selectors: []string{"gpu", "zone=c"}, CPU: 1000})
		put(targets, target("n", 1, "zone=a"))
		Expect(usageAt(targets, "n").CPU).To(Equal(int64(101)), "in and absent")
		put(targets, target("n", 2, "zone=c"))
		Expect(usageAt(targets, "n").CPU).To(Equal(int64(1110)), "left in, joined notin and or")
		put(targets, target("n", 3, "zone=b,gpu=true"))
		Expect(usageAt(targets, "n").CPU).To(Equal(int64(1011)), "joined in, left absent, kept notin and or")
		put(targets, target("n", 4, "zone=a"))
		Expect(usageAt(targets, "n").CPU).To(Equal(int64(101)), "back where it started")
		remove(targets, types.NamespacedName{Name: "n"})
		put(targets, target("n", 5, ""))
		Expect(usageAt(targets, "n").CPU).To(Equal(int64(110)), "a target with no labels: notin and absent")
	})
	ginkgo.It("should re-resolve a source whose selector changes, and leave an equal one as it was", func() {
		sources, targets, idx := newSelected()
		Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		put(targets, target("a", 1, "zone=a"))
		put(targets, target("b", 1, "zone=b"))
		sources.Feed("ds", selecting{Selectors: []string{"zone=a"}, CPU: 1})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{1, 0}))
		sources.Feed("ds", selecting{Selectors: []string{"zone=b"}, CPU: 1})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{0, 1}))
		sources.Feed("ds", selecting{Selectors: []string{"zone=b"}, CPU: 3})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{0, 3}), "an equal selector, a new value")
		sources.Feed("ds", selecting{})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{0, 0}), "a source gone")
	})
	ginkgo.It("should change a tiered selector's winner as a later tier appears, and back as it goes", func() {
		sources, targets := NewStore[string, selecting, struct{}, struct{}](), objectStore[string, *corev1.Node, poolFields, struct{}]()
		byID := NewIndex(targets, func(_ string, e targetEntry) []string {
			if id, ok := e.Object.Labels["id"]; ok {
				return []string{id}
			}
			return nil
		})
		Derive(sources.Reader, targets, func(_ string, e Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
			return Tiered[string](IndexTerm(byID, e.Object.Name), KeyTerm(targets.Reader, e.Object.Name))
		}, selectingUsage, usageField)
		put(targets, target("p", 1, ""))
		sources.Feed("s", selecting{Name: "p", CPU: 1})
		Expect(usageAt(targets, "p").CPU).To(Equal(int64(1)), "only the name tier holds a key")
		put(targets, target("q", 1, "id=p"))
		Expect([]int64{usageAt(targets, "p").CPU, usageAt(targets, "q").CPU}).To(Equal([]int64{0, 1}), "the earlier tier appeared and wins")
		put(targets, target("q", 2, ""))
		Expect([]int64{usageAt(targets, "p").CPU, usageAt(targets, "q").CPU}).To(Equal([]int64{1, 0}), "the earlier tier left")
		remove(targets, types.NamespacedName{Name: "p"})
		Expect(usageAt(targets, "p").CPU).To(BeZero(), "the name tier went: nothing waits for p")
		put(targets, target("r", 1, ""))
		Expect(usageAt(targets, "r").CPU).To(BeZero(), "no tier holds a key")
		put(targets, target("p", 2, ""))
		Expect(usageAt(targets, "p").CPU).To(Equal(int64(1)), "the name tier appeared")
	})
	ginkgo.It("should resolve a reverse lookup through the target's index, and follow its entries' values", func() {
		sources, targets := NewStore[string, selecting, struct{}, struct{}](), objectStore[string, *corev1.Node, poolFields, struct{}]()
		mounts := NewIndex(targets, func(_ string, e targetEntry) []string {
			if m := e.Object.Labels["mounts"]; m != "" {
				return strings.Split(m, ".")
			}
			return nil
		})
		Derive(sources.Reader, targets, func(k string, _ Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
			return Containing(mounts, k)
		}, selectingUsage, usageField)
		put(targets, target("pod1", 1, "mounts=v1.v2"))
		sources.Feed("v1", selecting{CPU: 1})
		sources.Feed("v2", selecting{CPU: 10})
		Expect(usageAt(targets, "pod1").CPU).To(Equal(int64(11)))
		put(targets, target("pod2", 1, "mounts=v2"))
		Expect(usageAt(targets, "pod2").CPU).To(Equal(int64(10)), "a new target that names v2")
		put(targets, target("pod1", 2, "mounts=v1"))
		Expect(usageAt(targets, "pod1").CPU).To(Equal(int64(1)), "a target that stopped naming v2")
		sources.Feed("v1", selecting{CPU: 5})
		Expect(usageAt(targets, "pod1").CPU).To(Equal(int64(5)), "a source's new value, to the keys it resolves to")
	})
	ginkgo.It("should share a reverse lookup's keys with its index as they grow past a slice's and shrink back, matching a recount", func() {
		r := rand.New(rand.NewPCG(3, 9)) //nolint:gosec // a seeded source makes failures reproducible
		sources, targets := NewStore[string, selecting, struct{}, struct{}](), objectStore[string, *corev1.Node, poolFields, struct{}]()
		mounts := NewIndex(targets, func(_ string, e targetEntry) []string {
			if m := e.Object.Labels["mounts"]; m != "" {
				return strings.Split(m, ".")
			}
			return nil
		})
		d := Derive(sources.Reader, targets, func(k string, _ Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
			return Containing(mounts, k)
		}, selectingUsage, usageField)
		values := []string{"v1", "v2", "v3"}
		srcs, tgts := map[string]int64{}, map[string][]string{}
		for i := range 4000 {
			// The share of targets naming each value climbs and falls, so each one's keys cross keySetMax and keySetMin.
			share := 2 + 6*((i/800)%2)
			switch name := fmt.Sprint("t", r.IntN(150)); r.IntN(20) {
			case 0:
				v := values[r.IntN(len(values))]
				cpu := int64(r.IntN(4))
				if cpu == 0 {
					delete(srcs, v)
				} else {
					srcs[v] = cpu
				}
				sources.Feed(v, selecting{CPU: cpu})
			case 1:
				delete(tgts, name)
				remove(targets, types.NamespacedName{Name: name})
			default:
				var named []string
				for _, v := range values {
					if r.IntN(10) < share {
						named = append(named, v)
					}
				}
				tgts[name] = named
				put(targets, target(name, i+1, "mounts="+strings.Join(named, ".")))
			}
			if i%20 != 0 {
				continue
			}
			for name, named := range tgts {
				var want int64
				for _, v := range named {
					want += srcs[v]
				}
				Expect(usageAt(targets, name).CPU).To(Equal(want), "after step %d, target %s naming %v", i, name, named)
			}
			for v := range srcs {
				Expect(sameSet(d.slots[v].real.keys, mounts.lookup(v))).To(BeTrue(), "%s's record shares its index's keys, after step %d", v, i)
				Expect(d.selected.pos).NotTo(HaveKey(v), "%s's record keeps no positions", v)
			}
		}
	})
	ginkgo.It("should build the Terms of only the indexes a selector registers on", func() {
		sources, targets := NewStore[string, selecting, struct{}, struct{}](), objectStore[string, *corev1.Node, poolFields, struct{}]()
		mounts := NewIndex(targets, func(_ string, e targetEntry) []string {
			if m := e.Object.Labels["mounts"]; m != "" {
				return strings.Split(m, ".")
			}
			return nil
		})
		zones := NewIndex(targets, func(_ string, e targetEntry) []string {
			if z := e.Object.Labels["zone"]; z != "" {
				return []string{z}
			}
			return nil
		})
		Derive(sources.Reader, targets, func(k string, _ Entry[selecting, struct{}, struct{}]) GenericSelector[string] {
			return Containing(mounts, k)
		}, selectingUsage, usageField)
		watched := func() map[any]int {
			targets.s.mu.Lock()
			defer targets.s.mu.Unlock()
			return maps.Clone(targets.s.watched)
		}
		Expect(watched()).To(BeEmpty(), "no selector registers on any index")
		sources.Feed("v1", selecting{CPU: 1})
		sources.Feed("v2", selecting{CPU: 1})
		Expect(watched()).To(Equal(map[any]int{mounts: 2}), "each of v1's and v2's Terms, of mounts alone")
		Expect(watched()).NotTo(HaveKey(zones))
		put(targets, target("t", 1, "mounts=v1.v2,zone=a"))
		Expect(usageAt(targets, "t").CPU).To(Equal(int64(2)), "a write under a watched index touches its sources")
		sources.Feed("v1", selecting{})
		sources.Feed("v2", selecting{})
		Expect(watched()).To(BeEmpty(), "the selectors that registered went")
	})
	ginkgo.It("should match a recount over a random history of source and target writes", func() {
		r := rand.New(rand.NewPCG(7, 11)) //nolint:gosec // a seeded source makes failures reproducible
		selectorTexts := []string{"zone=a", "zone in (a,b)", "zone notin (a)", "zone", "!zone", "gpu", "!gpu,zone=b", ""}
		labelTexts := []string{"", "zone=a", "zone=b", "zone=c", "gpu=1", "zone=a,gpu=1", "zone=b,gpu=1"}
		for _, from := range []string{"Derive", "DeriveFrom"} {
			sources, targets, idx := newSelected()
			if from == "Derive" {
				Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
			} else {
				DeriveFrom(TileOf(sources.Reader, func(_ string, e Entry[selecting, struct{}, struct{}]) Semantic { return Semantic{V: e.Object} }), targets,
					func(_ string, t Semantic) GenericSelector[string] {
						return MatchingLabels(idx, Unfiltered[string, *corev1.Node, poolFields, struct{}]{}, parsed(t.V.(selecting).Selectors)...)
					},
					func(_ string, t Semantic) launchUsage {
						return launchUsage{usage: usage{CPU: t.V.(selecting).CPU, Count: 1}}
					}, usageField)
			}
			srcs, tgts := map[string]selecting{}, map[string]map[string]string{}
			for i := range 1500 {
				switch name := fmt.Sprintf("x%d", r.IntN(8)); r.IntN(5) {
				case 0:
					delete(srcs, name)
					sources.Feed(name, selecting{})
				case 1, 2:
					var texts []string
					for range 1 + r.IntN(2) {
						texts = append(texts, selectorTexts[r.IntN(len(selectorTexts))])
					}
					s := selecting{Selectors: texts, CPU: 1 + int64(r.IntN(5))}
					srcs[name] = s
					sources.Feed(name, s)
				case 3:
					delete(tgts, name)
					remove(targets, types.NamespacedName{Name: name})
				default:
					n := target(name, i+1, labelTexts[r.IntN(len(labelTexts))])
					tgts[name] = n.Labels
					put(targets, n)
				}
				for name, l := range tgts {
					var want poolUsage
					for _, s := range srcs {
						for _, sel := range parsed(s.Selectors) {
							if sel.Matches(labels.Set(l)) {
								want.CPU += s.CPU
								want.Count++
								break
							}
						}
					}
					Expect(usageAt(targets, name)).To(Equal(want), "%s, after step %d, target %s of %v", from, i, name, l)
				}
			}
		}
	})
	ginkgo.It("should keep only the label keys a selector references, and drop them once none does", func() {
		sources, targets, idx := newSelected()
		d := Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		put(targets, target("n", 1, "zone=a,arch=amd64"))
		sources.Feed("ds", selecting{Selectors: []string{"zone=a"}, CPU: 1})
		targets.s.lock()
		Expect(idx.watched).To(Equal(map[string]int{"zone": 1}))
		Expect(idx.byPair).To(HaveKey(labelPair{Key: "zone", Value: "a"}))
		Expect(idx.byPair).NotTo(HaveKey(labelPair{Key: "arch", Value: "amd64"}))
		targets.s.unlock()
		d.Remove()
		targets.s.lock()
		Expect(idx.watched).To(BeEmpty())
		Expect(idx.byPair).To(BeEmpty())
		Expect(idx.byKey).To(BeEmpty())
		targets.s.unlock()
		Expect(usageAt(targets, "n")).To(Equal(poolUsage{}), "a removed Derivation leaves nothing")
	})
})

var _ = ginkgo.Describe("GenericSelector holds", func() {
	admitAll := func(string, targetEntry) bool { return true }
	ginkgo.It("should move a live hold with its source's selector edit, recomputing the old and the new targets", func() {
		sources, targets, idx := newSelected()
		d := Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		put(targets, target("a", 1, "zone=a"))
		put(targets, target("b", 1, "zone=b"))
		sources.Feed("nc", selecting{Selectors: []string{"zone=a"}, CPU: 1})
		_, _, ok := d.Reserve("nc", []string{"a"}, func(launchUsage, bool) launchUsage { return launchUsage{usage: usage{CPU: 8, Count: 1}} }, 0, nil, admitAll)
		Expect(ok).To(BeTrue())
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{8, 0}), "the hold counts in place of the real 1")
		sources.Feed("nc", selecting{Selectors: []string{"zone=b"}, CPU: 1})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{0, 8}), "the hold moved with the selector")
		put(targets, target("a", 2, "zone=b"))
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{8, 8}), "and with a relabel that joins it")
		sources.Feed("nc", selecting{Selectors: []string{"zone=b"}, CPU: 2, Launched: true})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{2, 2}), "covered, the real contribution where the selector resolves")
	})
	ginkgo.It("should not admit a moved hold again", func() {
		sources, targets, idx := newSelected()
		d := Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		put(targets, target("a", 1, "zone=a"))
		put(targets, target("b", 1, "zone=b"))
		sources.Feed("nc", selecting{Selectors: []string{"zone=a"}, CPU: 1})
		admitted := map[string]int{}
		_, _, ok := d.Reserve("nc", []string{"a"}, func(launchUsage, bool) launchUsage { return launchUsage{usage: usage{CPU: 8, Count: 1}} }, 0, nil,
			func(k string, _ targetEntry) bool { admitted[k]++; return k == "a" })
		Expect(ok).To(BeTrue())
		sources.Feed("nc", selecting{Selectors: []string{"zone=b"}, CPU: 1})
		Expect(usageAt(targets, "b").CPU).To(Equal(int64(8)), "held at b, which admit would refuse")
		Expect(admitted).To(Equal(map[string]int{"a": 1}), "admit ran at Reserve alone")
	})
	ginkgo.It("should re-resolve a planned hold once its source appears", func() {
		sources, targets, idx := newSelected()
		d := Derive(sources.Reader, targets, labelSelected(idx), selectingUsage, usageField)
		put(targets, target("a", 1, "zone=a"))
		put(targets, target("b", 1, "zone=b"))
		_, _, ok := d.Reserve("planned", []string{"a"}, func(launchUsage, bool) launchUsage { return launchUsage{usage: usage{CPU: 8, Count: 1}} }, 0, nil, admitAll)
		Expect(ok).To(BeTrue())
		put(targets, target("b", 2, "zone=a"))
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{8, 0}), "a planned hold keeps Reserve's keys")
		sources.Feed("planned", selecting{Selectors: []string{"zone=a"}, CPU: 1})
		Expect([]int64{usageAt(targets, "a").CPU, usageAt(targets, "b").CPU}).To(Equal([]int64{8, 8}), "its selector took over once it appeared")
	})
})
