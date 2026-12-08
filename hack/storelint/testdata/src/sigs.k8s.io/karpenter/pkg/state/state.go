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

type Entry[O, D, I any] struct {
	Object  O
	Derived D
	Intent  I
}

type Intended[V any] struct{ Value V }

type Reader[K comparable, O, D, I any] struct{}

func (Reader[K, O, D, I]) Subscribe(func()) func() { return func() {} }
func (Reader[K, O, D, I]) Source(any) any          { return nil }
func (Reader[K, O, D, I]) Get(K, ...client.GetOption) (Entry[O, D, I], bool) {
	return Entry[O, D, I]{}, false
}
func (Reader[K, O, D, I]) List(...client.ListOption) iter.Seq2[K, Entry[O, D, I]] {
	return func(func(K, Entry[O, D, I]) bool) {}
}

type Index[K comparable, O, D, I any, V comparable] struct{}

func (*Index[K, O, D, I, V]) List(V, ...client.ListOption) iter.Seq2[K, Entry[O, D, I]] {
	return func(func(K, Entry[O, D, I]) bool) {}
}

type Store[K comparable, O, D, I any] struct{ Reader[K, O, D, I] }

func (s *Store[K, O, D, I]) Start(context.Context) error { return nil }

func NewObjectStore[K comparable, O, D, I any]() *Store[K, O, D, I] { return &Store[K, O, D, I]{} }

func NewStore[K comparable, O, D, I any]() *Store[K, O, D, I] { return &Store[K, O, D, I]{} }

type Derivation struct{}

func (Derivation) Remove() {}

// Reserve holds value for source against keys while admit accepts.
func (*Derivation) Reserve(source string, keys []string, value any, ttl any, replacing []string, admit func(string, any) bool) (*Hold, string, bool) {
	return nil, "", false
}

// Hold is what Reserve holds.
type Hold struct{}

func (*Hold) Release() {}

func Derive[K1, K2 comparable, O1, D1, I1, O2, D2, I2 any](Reader[K1, O1, D1, I1], *Store[K2, O2, D2, I2], ...any) *Derivation {
	return &Derivation{}
}

type Tile[K comparable, O, D, I, T any] struct{}

func TileOf[K comparable, O, D, I, T any](Reader[K, O, D, I], func(K, Entry[O, D, I]) T) *Tile[K, O, D, I, T] {
	return &Tile[K, O, D, I, T]{}
}

func DeriveFrom[K1, K2 comparable, O1, D1, I1, T, O2, D2, I2 any](*Tile[K1, O1, D1, I1, T], *Store[K2, O2, D2, I2], ...any) *Derivation {
	return &Derivation{}
}

type Intent[K comparable, O, D, I, V any] struct{}

func NewIntent[K comparable, O, D, I, V any](*Store[K, O, D, I], func(*I) *Intended[V]) *Intent[K, O, D, I, V] {
	return &Intent[K, O, D, I, V]{}
}

func (*Intent[K, O, D, I, V]) Update(K, *Entry[O, D, I]) error { return nil }

func NewIndex[K comparable, O, D, I any, V comparable](*Store[K, O, D, I], func(K, Entry[O, D, I]) []V) *Index[K, O, D, I, V] {
	return &Index[K, O, D, I, V]{}
}
