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
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

// sources are the Objects each test object store follows, by its core, which a test fills as an informer would.
var sources sync.Map

// objectStore returns an object store that follows Objects the test fills with put, remove and relist.
func objectStore[K comparable, S client.Object, D any](opts ...StoreOption) *Store[K, S, D] {
	return objectStoreOf[K, S, D](statetest.NewObjects(), opts...)
}

// objectStoreOf returns an object store that follows from's informer of S, through the overlay.
func objectStoreOf[K comparable, S client.Object, D any](from *statetest.Objects, opts ...StoreOption) *Store[K, S, D] {
	s := NewObjectStore[K, S, D](from.Source(newObject[S]()), opts...)
	sources.Store(s.s, from)
	return s
}

// newObject returns a new, empty S, an API object's pointer type.
func newObject[S client.Object]() S {
	return reflect.New(reflect.TypeFor[S]().Elem()).Interface().(S)
}

// named returns a new S with only the name name.
func named[S client.Object](name types.NamespacedName) S {
	obj := newObject[S]()
	obj.SetNamespace(name.Namespace)
	obj.SetName(name.Name)
	return obj
}

func objectsOf[K comparable, O, D any](s *Store[K, O, D]) *statetest.Objects {
	o, _ := sources.Load(s.s)
	return o.(*statetest.Objects)
}

// put shows the store a version of obj, as its informer would.
func put[K comparable, O, D any](s *Store[K, O, D], obj client.Object) {
	objectsOf(s).Put(obj)
}

// remove shows the store that the object named name is gone, as its informer would.
func remove[K comparable, O client.Object, D any](s *Store[K, O, D], name types.NamespacedName) {
	objectsOf(s).Remove(named[O](name))
}

// relist makes objs the objects among those named in scope, as an informer's relist would.
func relist[K comparable, O client.Object, D any](s *Store[K, O, D], objs []O, scope []types.NamespacedName) {
	listed := map[types.NamespacedName]bool{}
	for _, obj := range objs {
		listed[client.ObjectKeyFromObject(obj)] = true
		put(s, obj)
	}
	for _, name := range scope {
		if !listed[name] {
			remove(s, name)
		}
	}
}
