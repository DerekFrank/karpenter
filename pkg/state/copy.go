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
	"reflect"
)

// copierOf returns a func that deep-copies a T, such as an entry's Intent, so that a caller that changes what it reads
// changes nothing in the store, or nil when assigning a T copies it deeply, as it does an Intent of times, strings and
// numbers, and Get skips the copy. A type with a DeepCopy method that returns its own type copies through it. Otherwise
// each map, slice, array, pointer and interface reached through an exported field is copied. An unexported field is
// shared, since only its own package can reach it, and a func or a channel is shared.
func copierOf[T any]() func(T) T {
	t := reflect.TypeFor[T]()
	if !holdsReferences(t, map[reflect.Type]bool{}) {
		return nil
	}
	return func(v T) T {
		return copyValue(reflect.ValueOf(&v).Elem()).Interface().(T)
	}
}

// holdsReferences returns whether assigning a t shares something a caller could change through the copy: a map, slice,
// pointer or interface reached through exported fields.
func holdsReferences(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Map, reflect.Slice, reflect.Pointer, reflect.Interface:
		return true
	case reflect.Array:
		return holdsReferences(t.Elem(), seen)
	case reflect.Struct:
		for f := range t.Fields() {
			if f.IsExported() && holdsReferences(f.Type, seen) {
				return true
			}
		}
	}
	return false
}

// copyValue returns a deep copy of v, as copierOf describes.
func copyValue(v reflect.Value) reflect.Value {
	t := v.Type()
	out := reflect.New(t).Elem()
	if t.Kind() == reflect.Pointer {
		if m, ok := deepCopyMethod(t, t); ok {
			if v.IsNil() {
				return out
			}
			return m.Func.Call([]reflect.Value{v})[0]
		}
	} else if m, ok := deepCopyMethod(reflect.PointerTo(t), t); ok {
		p := reflect.New(t)
		p.Elem().Set(v)
		return m.Func.Call([]reflect.Value{p})[0]
	}
	switch t.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.New(t.Elem()))
		out.Elem().Set(copyValue(v.Elem()))
	case reflect.Slice:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.MakeSlice(t, v.Len(), v.Len()))
		for i := range v.Len() {
			out.Index(i).Set(copyValue(v.Index(i)))
		}
	case reflect.Map:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.MakeMapWithSize(t, v.Len()))
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(it.Key(), copyValue(it.Value()))
		}
	case reflect.Interface:
		if v.IsNil() {
			return out
		}
		out.Set(copyValue(v.Elem()))
	case reflect.Array:
		for i := range v.Len() {
			out.Index(i).Set(copyValue(v.Index(i)))
		}
	case reflect.Struct:
		out.Set(v)
		for i := range t.NumField() {
			if t.Field(i).IsExported() {
				out.Field(i).Set(copyValue(v.Field(i)))
			}
		}
	default:
		out.Set(v)
	}
	return out
}

// deepCopyMethod returns recv's DeepCopy method, if it has one that returns a t.
func deepCopyMethod(recv, t reflect.Type) (reflect.Method, bool) {
	m, ok := recv.MethodByName("DeepCopy")
	return m, ok && m.Type.NumIn() == 1 && m.Type.NumOut() == 1 && m.Type.Out(0) == t
}
