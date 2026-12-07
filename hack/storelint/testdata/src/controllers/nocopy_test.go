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

package controllers

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// A test that changes the store's object changes what every other spec reads.
func TestWritesHeldObjects(t *testing.T) {
	var pools *cluster.Fleets
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Object.Labels["a"] = "b"                   // want `shared.Object.Labels\["a"\] writes through an object a store holds`
	shared.Object.StatusConditions().SetTrue("Ready") // want `shared.Object writes through an object a store holds`
	copied, _ := pools.Get("a")
	copied.Object.Labels["a"] = "b"
	copied.Object.StatusConditions().SetTrue("Ready")
}

// The Intent of an entry read without a copy holds the store's maps, slices and pointers; its own fields are the
// caller's copy.
func TestWritesHeldIntent(t *testing.T) {
	var pools *cluster.Fleets
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Intent.Pods.Value["a"] = true  // want `shared.Intent.Pods.Value\["a"\] writes through an object a store holds`
	delete(shared.Intent.Pods.Value, "a") // want `shared.Intent.Pods.Value writes through an object a store holds`
	pods := shared.Intent.Pods.Value
	pods["b"] = true // want `pods\["b"\] writes through an object a store holds`
	shared.Intent.Size.Value = 1
	shared.Intent.Pods.Value = map[string]bool{}
	copied, _ := pools.Get("a")
	copied.Intent.Pods.Value["a"] = true
	delete(copied.Intent.Pods.Value, "a")
}

// A write of an entry's Derived is the Derived rule's, and only its.
func TestWritesDerived(t *testing.T) {
	var nodeClaims *cluster.NodeClaims
	shared, _ := nodeClaims.Get("a", client.UnsafeDisableDeepCopy)
	shared.Derived.Linked.Node.Name = "a" // want `shared.Derived.Linked.Node.Name writes an entry's Derived`
}
