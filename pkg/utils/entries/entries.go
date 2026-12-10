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

// Package entries collects the entries a store's List, or an Index's List, yields. It keeps the List's copy semantics:
// with client.UnsafeDisableDeepCopy the objects are the store's own, read-only.
package entries

import (
	"iter"

	"github.com/awslabs/operatorpkg/state"
)

// Objects returns the object of each entry seq yields.
func Objects[K comparable, O, D any](seq iter.Seq2[K, state.Entry[O, D]]) []O {
	return ObjectsWhere(seq, func(state.Entry[O, D]) bool { return true })
}

// ObjectsWhere returns the object of each entry seq yields that keep keeps.
func ObjectsWhere[K comparable, O, D any](seq iter.Seq2[K, state.Entry[O, D]], keep func(state.Entry[O, D]) bool) []O {
	var objects []O
	for _, e := range seq {
		if keep(e) {
			objects = append(objects, e.Object)
		}
	}
	return objects
}

// Where returns each entry seq yields that keep keeps.
func Where[K comparable, O, D any](seq iter.Seq2[K, state.Entry[O, D]], keep func(state.Entry[O, D]) bool) []state.Entry[O, D] {
	var kept []state.Entry[O, D]
	for _, e := range seq {
		if keep(e) {
			kept = append(kept, e)
		}
	}
	return kept
}
