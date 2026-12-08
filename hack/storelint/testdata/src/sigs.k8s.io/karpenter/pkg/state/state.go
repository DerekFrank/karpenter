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

// Package state is a stand-in for pkg/state's builders.
package state

import (
	"context"
	"iter"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

type Entry[O, D any] struct {
	Object  O
	Derived D
}

type Reader[K comparable, O, D any] struct{}

func (Reader[K, O, D]) Subscribe(func()) func() { return func() {} }
func (Reader[K, O, D]) Source(any) any          { return nil }
func (Reader[K, O, D]) Get(K, ...client.GetOption) (Entry[O, D], bool) {
	return Entry[O, D]{}, false
}
func (Reader[K, O, D]) List(...client.ListOption) iter.Seq2[K, Entry[O, D]] {
	return func(func(K, Entry[O, D]) bool) {}
}

type Index[K comparable, O, D any, V comparable] struct{}

func (*Index[K, O, D, V]) List(V, ...client.ListOption) iter.Seq2[K, Entry[O, D]] {
	return func(func(K, Entry[O, D]) bool) {}
}

type Store[K comparable, O, D any] struct{ Reader[K, O, D] }

func (s *Store[K, O, D]) Start(context.Context) error { return nil }

func NewObjectStore[K comparable, O, D any]() *Store[K, O, D] { return &Store[K, O, D]{} }

func NewStore[K comparable, O, D any]() *Store[K, O, D] { return &Store[K, O, D]{} }

type Derivation struct{}

func (Derivation) Remove() {}

// Reserve holds value for source against keys while admit accepts.
func (*Derivation) Reserve(source string, keys []string, value any, ttl any, replacing []string, admit func(string, any) bool) (*Hold, string, bool) {
	return nil, "", false
}

// Hold is what Reserve holds.
type Hold struct{}

func (*Hold) Release() {}

func Derive[K1, K2 comparable, O1, D1, O2, D2 any](Reader[K1, O1, D1], *Store[K2, O2, D2], ...any) *Derivation {
	return &Derivation{}
}

type Tile[K comparable, O, D, T any] struct{}

func TileOf[K comparable, O, D, T any](Reader[K, O, D], func(K, Entry[O, D]) T) *Tile[K, O, D, T] {
	return &Tile[K, O, D, T]{}
}

func DeriveFrom[K1, K2 comparable, O1, D1, T, O2, D2 any](*Tile[K1, O1, D1, T], *Store[K2, O2, D2], ...any) *Derivation {
	return &Derivation{}
}

func NewIndex[K comparable, O, D any, V comparable](*Store[K, O, D], func(K, Entry[O, D]) []V) *Index[K, O, D, V] {
	return &Index[K, O, D, V]{}
}
