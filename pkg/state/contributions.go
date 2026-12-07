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

import "reflect"

// Count is a contribution of n to an int field that sums every source's, such as one to a NodePool's count of Drifted
// NodeClaims. The zero Count contributes nothing.
type Count int

// Update returns f with n in place of prev.
func (n Count) Update(f int, prev Count) int { return f + int(n) - int(prev) }

// Equal compares counts directly, so an unchanged one costs a comparison and no reflection.
func (n Count) Equal(o Count) bool { return n == o }

// Covers returns whether the real count counts anything. A field whose holds need more of the real record to end has a
// contribution of its own.
func (n Count) Covers(Count) bool { return n != 0 }

// Sum is a contribution of x to a float64 field that sums every source's, such as a pod's eviction cost to its Node's
// disruption cost. The zero Sum contributes nothing.
type Sum float64

// Update returns f with x in place of prev.
func (x Sum) Update(f float64, prev Sum) float64 { return f + (float64(x) - float64(prev)) }

// Equal compares sums directly, so an unchanged one costs a comparison and no reflection.
func (x Sum) Equal(o Sum) bool { return x == o }

// Covers returns whether the real sum adds anything.
func (x Sum) Covers(Sum) bool { return x != 0 }

// Value is a contribution that sets a field to V, for a join such as a Node onto its NodeClaim's entry: Update sets the
// field to V, so the zero Value, which removes a source, zeroes it. It keeps the contribution laws only while each key
// has at most one contributor: a second source contributing to the same key overwrites the first, and the first one's
// removal zeroes the field the second still contributes to. A field many sources fold into is a Count, a Sum or a
// contribution of its own.
type Value[V any] struct{ V V }

// Update returns the value.
func (v Value[V]) Update(V, Value[V]) V { return v.V }

// equaler is a V that compares itself to another, cheaper than reflection would.
type equaler[V any] interface{ Equal(V) bool }

// Equal compares the values with V's own Equal when V has one, such as a value that's the same when it holds
// the same maps, which reflection would walk, and with reflect.DeepEqual otherwise. A V that compares unequal though
// the field would read the same, such as an equal quantity in another form, costs a write.
func (v Value[V]) Equal(o Value[V]) bool {
	if e, ok := any(v.V).(equaler[V]); ok {
		return e.Equal(o.V)
	}
	return reflect.DeepEqual(v.V, o.V)
}

// Covers returns whether the real value isn't the zero V, compared as Equal compares.
func (v Value[V]) Covers(Value[V]) bool { return !v.Equal(Value[V]{}) }
