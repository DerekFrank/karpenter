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

// Package bound binds an index descriptor to the store it's built into, for the indexes cluster.State exports, so that
// a reader that holds one lists it without the store.
package bound

import (
	"iter"

	"github.com/awslabs/operatorpkg/state"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Index is an index descriptor bound to a Reader of the store it's built into.
type Index[K comparable, O, D any, V comparable] struct {
	idx    *state.Index[K, O, D, V]
	reader state.Reader[K, O, D]
}

// New binds idx to reader, a Reader of a store built with it.
func New[K comparable, O, D any, V comparable](idx *state.Index[K, O, D, V], reader state.Reader[K, O, D]) *Index[K, O, D, V] {
	return &Index[K, O, D, V]{idx: idx, reader: reader}
}

// List returns the entries indexed under v, as the descriptor's List of the store does.
func (x *Index[K, O, D, V]) List(v V, opts ...client.ListOption) iter.Seq2[K, state.Entry[O, D]] {
	return x.idx.List(x.reader, v, opts...)
}
