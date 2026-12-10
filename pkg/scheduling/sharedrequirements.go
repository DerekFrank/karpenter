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

package scheduling

import (
	"maps"
	"reflect"

	"github.com/awslabs/operatorpkg/option"
	"k8s.io/apimachinery/pkg/util/sets"
)

// SharedRequirements are Requirements many readers share, such as a Node's, derived once from its labels onto its
// entry in cluster state: they expose only reads, so no reader can change what another reads. Clone returns
// Requirements a reader may change. The zero SharedRequirements hold no requirement.
type SharedRequirements struct{ r Requirements }

// Share returns r as SharedRequirements, which take it over: the caller never changes r again.
func Share(r Requirements) SharedRequirements { return SharedRequirements{r: r} }

// Compatible is Requirements.Compatible, of the shared requirements.
func (s SharedRequirements) Compatible(requirements Requirements, options ...option.Function[CompatibilityOptions]) error {
	return s.r.Compatible(requirements, options...)
}

// IsCompatible is Requirements.IsCompatible, of the shared requirements.
func (s SharedRequirements) IsCompatible(requirements Requirements, options ...option.Function[CompatibilityOptions]) bool {
	return s.r.IsCompatible(requirements, options...)
}

// Intersects is Requirements.Intersects, of the shared requirements.
func (s SharedRequirements) Intersects(requirements Requirements) error {
	return s.r.Intersects(requirements)
}

// Has returns whether the shared requirements hold a requirement on key.
func (s SharedRequirements) Has(key string) bool { return s.r.Has(key) }

// Keys returns the keys of the shared requirements, in a new set.
func (s SharedRequirements) Keys() sets.Set[string] { return s.r.Keys() }

// Len returns how many keys the shared requirements hold.
func (s SharedRequirements) Len() int { return len(s.r) }

// Clone returns a copy of the shared requirements, each Requirement copied, which the caller may change.
func (s SharedRequirements) Clone() Requirements {
	clone := make(Requirements, len(s.r))
	for key, r := range s.r {
		clone[key] = r.clone()
	}
	return clone
}

// Equal returns whether s and o hold the same requirements: shared ones are (Same), without comparing them, so a
// comparison of a value carried unchanged from the entry it was derived on costs a pointer compare; others are equal by
// Requirements.Equal.
func (s SharedRequirements) Equal(o SharedRequirements) bool { return s.Same(o) || s.r.Equal(o.r) }

// Same returns whether s and o share the same requirements, by reference: SharedRequirements never change, so the same
// ones are equal.
func (s SharedRequirements) Same(o SharedRequirements) bool {
	return reflect.ValueOf(s.r).UnsafePointer() == reflect.ValueOf(o.r).UnsafePointer()
}

func (s SharedRequirements) String() string { return s.r.String() }

// clone returns a copy of r, whose values the caller may change.
func (r *Requirement) clone() *Requirement {
	return &Requirement{Key: r.Key, complement: r.complement, values: maps.Clone(r.values), gte: r.gte, lte: r.lte, minValues: r.minValues}
}
