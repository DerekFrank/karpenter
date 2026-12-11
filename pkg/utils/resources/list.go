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

package resources

import (
	"slices"
	"strings"

	"github.com/samber/lo"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// List is a resource list as its nonzero quantities sorted by name, nil for none: a fraction of a ResourceList's size,
// and written in one allocation. A List is never changed once built, so lists share their quantities.
type List []Amount

// Amount is a List's quantity of a resource.
type Amount struct {
	Name     v1.ResourceName
	Quantity resource.Quantity
}

// ListOf returns rl's nonzero quantities, but for skip's, as a List.
func ListOf(rl v1.ResourceList, skip v1.ResourceName) List {
	n := 0
	for name, q := range rl {
		if name != skip && !q.IsZero() {
			n++
		}
	}
	if n == 0 {
		return nil
	}
	l := make(List, 0, n)
	for name, q := range rl {
		if name != skip && !q.IsZero() {
			l = append(l, Amount{Name: name, Quantity: q.DeepCopy()})
		}
	}
	slices.SortFunc(l, func(a, b Amount) int { return strings.Compare(string(a.Name), string(b.Name)) })
	return l
}

// CeilingLists returns Ceiling's requests and limits of pod as Lists, without skip's quantities. A pod of containers
// alone, without overhead or pod-level resources, whose status holds what its spec requests, as one that isn't resizing
// does, sums its containers' lists into them, without the maps Ceiling builds.
func CeilingLists(pod *v1.Pod, skip v1.ResourceName) (requests, limits List) {
	if len(pod.Spec.InitContainers) != 0 || pod.Spec.Overhead != nil || pod.Spec.Resources != nil || !statusRequestsSpec(pod) {
		ceiling := Ceiling(pod)
		return ListOf(ceiling.Requests, skip), ListOf(ceiling.Limits, skip)
	}
	return sumContainers(pod.Spec.Containers, false, skip), sumContainers(pod.Spec.Containers, true, skip)
}

// sumContainers returns the sum of the containers' requests, or their limits, as a List, without skip's quantities.
func sumContainers(containers []v1.Container, limits bool, skip v1.ResourceName) List {
	of := func(c *v1.Container) v1.ResourceList {
		return lo.Ternary(limits, c.Resources.Limits, c.Resources.Requests)
	}
	if len(containers) == 1 {
		return ListOf(of(&containers[0]), skip)
	}
	n := 0
	for i := range containers {
		n += len(of(&containers[i]))
	}
	if n == 0 {
		return nil
	}
	l := make(List, 0, n)
	for i := range containers {
		for name, q := range of(&containers[i]) {
			if name == skip {
				continue
			}
			if j := slices.IndexFunc(l, func(a Amount) bool { return a.Name == name }); j >= 0 {
				l[j].Quantity.Add(q)
			} else {
				l = append(l, Amount{Name: name, Quantity: q.DeepCopy()})
			}
		}
	}
	l = slices.DeleteFunc(l, func(a Amount) bool { return a.Quantity.IsZero() })
	if len(l) == 0 {
		return nil
	}
	slices.SortFunc(l, func(a, b Amount) int { return strings.Compare(string(a.Name), string(b.Name)) })
	return slices.Clip(l)
}

// Update returns a new List of f's quantities plus l's less prev's, or f itself if l and prev are equal.
func (l List) Update(f List, prev List) List {
	if l.Equal(prev) {
		return f
	}
	n := 0
	merge3(f, l, prev, func(v1.ResourceName, resource.Quantity) { n++ })
	if n == 0 {
		return nil
	}
	out := make(List, 0, n)
	merge3(f, l, prev, func(name v1.ResourceName, q resource.Quantity) { out = append(out, Amount{Name: name, Quantity: q}) })
	return slices.Clip(out)
}

// merge3 calls fn, in order of name, with each resource of a, b or c and its quantity in a plus b less c, if it's
// nonzero.
func merge3(a, b, c List, fn func(v1.ResourceName, resource.Quantity)) {
	i, j, k := 0, 0, 0
	for i < len(a) || j < len(b) || k < len(c) {
		var name v1.ResourceName
		first := true
		for _, l := range [3]struct {
			list List
			at   int
		}{{a, i}, {b, j}, {c, k}} {
			if l.at < len(l.list) && (first || l.list[l.at].Name < name) {
				name, first = l.list[l.at].Name, false
			}
		}
		var q resource.Quantity
		if i < len(a) && a[i].Name == name {
			q = a[i].Quantity.DeepCopy()
			i++
		}
		if j < len(b) && b[j].Name == name {
			q.Add(b[j].Quantity)
			j++
		}
		if k < len(c) && c[k].Name == name {
			q.Sub(c[k].Quantity)
			k++
		}
		if !q.IsZero() {
			fn(name, q)
		}
	}
}

// Equal returns whether l and o hold equal quantities of the same resources.
func (l List) Equal(o List) bool {
	return slices.EqualFunc(l, o, func(a, b Amount) bool { return a.Name == b.Name && a.Quantity.Cmp(b.Quantity) == 0 })
}

// Covers returns false: nothing holds a List.
func (List) Covers(List) bool { return false }

// Get returns a copy of l's quantity of name, zero if it has none.
func (l List) Get(name v1.ResourceName) resource.Quantity {
	if i, ok := slices.BinarySearchFunc(l, name, func(a Amount, n v1.ResourceName) int {
		return strings.Compare(string(a.Name), string(n))
	}); ok {
		return l[i].Quantity.DeepCopy()
	}
	return resource.Quantity{}
}

// Cpu returns a copy of l's CPU, as ResourceList's Cpu does.
func (l List) Cpu() *resource.Quantity {
	q := l.Get(v1.ResourceCPU)
	if q.Format == "" {
		q.Format = resource.DecimalSI
	}
	return &q
}

// ResourceList returns l's quantities in a new ResourceList, with a pods quantity of pods if pods is positive.
func (l List) ResourceList(pods int) v1.ResourceList {
	rl := make(v1.ResourceList, len(l)+1)
	for _, a := range l {
		rl[a.Name] = a.Quantity.DeepCopy()
	}
	if pods > 0 {
		rl[v1.ResourcePods] = *resource.NewQuantity(int64(pods), resource.DecimalExponent)
	}
	return rl
}

// Ref is a contribution of a resource list it holds rather than copies, such as an object's status.capacity, which is
// never changed, plus one Node if Node is set, in place of any the list holds: what a NodeClaim counts toward a limit,
// held at no cost of its own. The zero Ref contributes nothing.
type Ref struct {
	List v1.ResourceList
	Node bool
}

// Zero returns whether r contributes nothing.
func (r Ref) Zero() bool { return len(r.List) == 0 && !r.Node }

// oneNode is the quantity of one Node.
var oneNode = resource.MustParse("1")

// addTo adds r's quantities to sum, or takes them out of it if sub, and returns sum.
func (r Ref) addTo(sum v1.ResourceList, sub bool) v1.ResourceList {
	add := func(name v1.ResourceName, q resource.Quantity) {
		if sum == nil {
			sum = v1.ResourceList{}
		}
		current := sum[name]
		if sub {
			current.Sub(q)
		} else {
			current.Add(q)
		}
		sum[name] = current
	}
	for name, q := range r.List {
		if !r.Node || name != Node {
			add(name, q)
		}
	}
	if r.Node {
		add(Node, oneNode)
	}
	return sum
}

// Equal returns whether r and o hold equal quantities of the same resources.
func (r Ref) Equal(o Ref) bool {
	if r.Node != o.Node {
		return false
	}
	if !r.Node {
		return Resources(r.List).Equal(Resources(o.List))
	}
	n := 0
	for name, q := range r.List {
		if name == Node {
			continue
		}
		if oq, ok := o.List[name]; !ok || q.Cmp(oq) != 0 {
			return false
		}
		n++
	}
	_, node := o.List[Node]
	return len(o.List)-lo.Ternary(node, 1, 0) == n
}

// Covers returns false: nothing holds a Ref.
func (Ref) Covers(Ref) bool { return false }

// Update returns a new f with r in place of prev, or f itself if r and prev are equal.
func (r Ref) Update(f v1.ResourceList, prev Ref) v1.ResourceList {
	if r.Equal(prev) {
		return f
	}
	return Sum(f, [2]Ref{r}, [2]Ref{prev})
}

// Sum returns a new list of f plus add's quantities less sub's, without the resources it sums to zero, and nil once
// they all are.
func Sum(f v1.ResourceList, add, sub [2]Ref) v1.ResourceList {
	sum := Merge(f)
	for _, r := range add {
		sum = r.addTo(sum, false)
	}
	for _, r := range sub {
		sum = r.addTo(sum, true)
	}
	return nonzero(sum)
}
