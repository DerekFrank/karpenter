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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/karpenter/pkg/apis"
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// writeDirect writes parts of an object a read returned without a copy, which is the store's, and of one a read
// returned with a copy, which is the caller's.
func writeDirect(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Object.Conditions = nil        // want `shared.Object.Conditions writes through an object a store holds`
	shared.Object.Spec.Weights[0] = 1     // want `shared.Object.Spec.Weights\[0\] writes through an object a store holds`
	shared.Object.Spec.Weights[1]++       // want `shared.Object.Spec.Weights\[1\] writes through an object a store holds`
	*shared.Object.Spec.Replicas = 1      // want `\*shared.Object.Spec.Replicas writes through an object a store holds`
	shared.Object.Spec = apis.FleetSpec{} // want `shared.Object.Spec writes through an object a store holds`
	copied, _ := pools.Get("a")
	copied.Object.Conditions = nil
	copied.Object.Spec.Weights[0] = 1
	*copied.Object.Spec.Replicas = 1
	// Replacing the entry's object changes only the local entry.
	shared.Object = &apis.Fleet{}
}

// writeLocal writes through a local holding the store's object, or a part of it.
func writeLocal(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	pool := shared.Object
	pool.Conditions = nil // want `pool.Conditions writes through an object a store holds`
	labels := pool.Labels
	labels["a"] = "b" // want `labels\["a"\] writes through an object a store holds`
	// A copy of a struct holds the store's maps, slices and pointers, but its own fields.
	spec := pool.Spec
	spec.Weights[0] = 1
	spec.Replicas = nil
	spec.Limits["cpu"] = 1 // want `spec.Limits\["cpu"\] writes through an object a store holds`
	*spec.Replicas = 1     // want `\*spec.Replicas writes through an object a store holds`
	// A local reassigned to its own value is the caller's from then on.
	labels = map[string]string{}
	labels["a"] = "b"
	pool = pool.DeepCopy()
	pool.Conditions = nil
	// Ranging over the store's slice copies each element.
	for _, taint := range shared.Object.Spec.Taints {
		taint = "a"
		_ = taint
	}
}

// writePointer writes through a pointer to a part of the store's object.
func writePointer(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	spec := &shared.Object.Spec
	spec.Weights[0] = 1      // want `spec.Weights\[0\] writes through an object a store holds`
	*spec = apis.FleetSpec{} // want `\*spec writes through an object a store holds`
	weight := &spec.Weights[1]
	*weight = 2 // want `\*weight writes through an object a store holds`
	taint := &spec.Taints[0]
	*taint = "a" // want `\*taint writes through an object a store holds`
	copied := shared.Object.DeepCopy()
	own := &copied.Spec
	own.Weights[0] = 1
	*own = apis.FleetSpec{}
}

// writeMap stores and deletes map elements of the store's object.
func writeMap(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Object.Labels["a"] = "b"       // want `shared.Object.Labels\["a"\] writes through an object a store holds`
	shared.Object.Spec.Limits["cpu"] += 1 // want `shared.Object.Spec.Limits\["cpu"\] writes through an object a store holds`
	delete(shared.Object.Labels, "a")     // want `shared.Object.Labels writes through an object a store holds`
	clear(shared.Object.Spec.Limits)      // want `shared.Object.Spec.Limits writes through an object a store holds`
	_ = shared.Object.Labels["a"]
	copied := shared.Object.DeepCopy()
	copied.Labels["a"] = "b"
	delete(copied.Labels, "a")
	labels := map[string]string{"a": "b"}
	delete(labels, shared.Object.Labels["a"])
}

// writeSlice stores slice elements of the store's object, and appends to them.
func writeSlice(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Object.Spec.Taints[0] = "a"                                 // want `shared.Object.Spec.Taints\[0\] writes through an object a store holds`
	shared.Object.Spec.Taints[1:][0] = "a"                             // want `shared.Object.Spec.Taints\[1:\]\[0\] writes through an object a store holds`
	shared.Object.Spec.Taints = append(shared.Object.Spec.Taints, "a") // want `shared.Object.Spec.Taints writes through an object a store holds`
	taints := append([]string(nil), shared.Object.Spec.Taints...)
	taints[0] = "a"
	copied := shared.Object.DeepCopy()
	copied.Spec.Taints = append(copied.Spec.Taints, "a")
	copied.Spec.Taints[0] = "a"
}

// writeMethods calls the methods and functions that change the object they're called on.
func writeMethods(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Object.SetConditions(nil)                      // want `shared.Object writes through an object a store holds`
	shared.Object.SetLabels(nil)                          // want `shared.Object writes through an object a store holds`
	shared.Object.StatusConditions(true).SetTrue("Ready") // want `shared.Object writes through an object a store holds`
	controllerutil.AddFinalizer(shared.Object, "a")       // want `shared.Object writes through an object a store holds`
	controllerutil.RemoveFinalizer(shared.Object, "a")    // want `shared.Object writes through an object a store holds`
	_ = shared.Object.StatusConditions(true).Get("Ready")
	_ = controllerutil.ContainsFinalizer(shared.Object, "a")
	copied := shared.Object.DeepCopy()
	copied.SetConditions(nil)
	copied.StatusConditions().SetTrue("Ready")
	controllerutil.AddFinalizer(copied, "a")
}

// writeSources writes the objects of each source of the store's own: a range over an uncopied List, a pkg/cluster
// function's entries, a NodeView, and an entry the function is passed.
func writeSources(pools *cluster.Fleets, view cluster.NodeView, passed cluster.FleetEntry) {
	for _, e := range pools.List(client.UnsafeDisableDeepCopy) {
		e.Object.Conditions = nil // want `e.Object.Conditions writes through an object a store holds`
	}
	for _, e := range pools.List() {
		e.Object.Conditions = nil
	}
	for _, e := range cluster.LaunchedNodes() {
		e.Object.Conditions = nil // want `e.Object.Conditions writes through an object a store holds`
	}
	for _, nodeClaim := range cluster.Unlaunched() {
		nodeClaim.Conditions = nil // want `nodeClaim.Conditions writes through an object a store holds`
	}
	view.NodeClaim().Conditions = nil        // want `view.NodeClaim\(\).Conditions writes through an object a store holds`
	view.NodeClaim().Status.ProviderID = "a" // want `view.NodeClaim\(\).Status.ProviderID writes through an object a store holds`
	view.NodeClaim().DeepCopy().Status.ProviderID = "a"
	passed.Object.Conditions = nil // want `passed.Object.Conditions writes through an object a store holds`
}

// writeIntent writes the Intent of an entry read without a copy, whose maps are the store's, outside a test, where
// writing an intent at all is the intent rule's too.
func writeIntent(pools *cluster.Fleets) {
	shared, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	shared.Intent.Pods.Value["a"] = true // want `shared.Intent.Pods.Value\["a"\] writes through an object a store holds` `writes the intent cluster.FleetIntent.Pods in a package that holds no handle of it`
}
