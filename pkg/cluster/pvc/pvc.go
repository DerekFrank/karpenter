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

// Package pvc holds the store of the PersistentVolumeClaims' resolved CSI drivers, and the controller that resolves
// and feeds them. See pkg/cluster/AGENTS.md.
package pvc

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"
)

// Driver is a PersistentVolumeClaim's CSI driver, which Karpenter resolves with I/O from the PVC's
// PersistentVolume or StorageClass: a synthetic object, fed by the PVC driver controller. Driver is empty for a PVC
// whose volume no driver limits.
//
// +state:equal
type Driver struct {
	Driver string
	// VolumeName is the PersistentVolume the PVC is bound to (spec.volumeName), or "" for an unbound PVC: a Node's
	// termination matches a pod's PVCs to the VolumeAttachments it waits on by it.
	VolumeName string
	// StorageClassName is the StorageClass the PVC names (spec.storageClassName), or "" for none: the scheduler takes an
	// unbound PVC's topology requirements from it.
	StorageClassName string
	// Resolved is true for every driver the store holds, so that a PVC whose volume no driver limits, "", isn't the
	// zero driver, which Feed drops.
	Resolved bool
}

// Derived are the fields derived about a PVC's driver: none.
//
// +state:derived:store=PVC,key=types.NamespacedName,object=Driver
type Derived struct{}

// New returns the PVC driver store.
//
// The store is the resolved CSI drivers of the PersistentVolumeClaims, by namespaced name, which the PVC driver controller
// feeds. Each PVC's driver carries to the Volumes of the pods that mount it (pod.New's volumes), which a pod's
// contribution to its Node's usage reads.
//
//storelint:builder
func New() *Store { return state.NewStore[types.NamespacedName, Driver, Derived]() }

// Resolved returns whether cluster state holds the PVC's driver.
func Resolved(r Reader, pvc types.NamespacedName) bool {
	_, ok := r.Get(pvc)
	return ok
}
