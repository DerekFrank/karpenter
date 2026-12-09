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
// and feeds them. See pkg/state/AGENTS.md.
package pvc

import (
	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"
)

// Driver is a PersistentVolumeClaim's CSI driver, which Karpenter resolves with I/O from the PVC's
// PersistentVolume or StorageClass: a synthetic object, fed by the PVC driver controller. Driver is empty for a PVC
// whose volume no driver limits.
type Driver struct {
	Driver string
	// Resolved is true for every driver the store holds, so that a PVC whose volume no driver limits, "", isn't the
	// zero driver, which Feed drops.
	Resolved bool
}

// Equal compares the drivers.
func (d Driver) Equal(o Driver) bool { return d == o }

// Entry is a PVC's entry.
type Entry = state.Entry[Driver, struct{}]

// Store is the resolved CSI drivers of the PersistentVolumeClaims, by namespaced name, which a feed reports. Each PVC's
// driver carries to the Volumes of the pods that mount it (pod's DeriveVolumes), which a pod's contribution to its
// Node's usage reads.
type Store struct {
	state.Reader[types.NamespacedName, Driver, struct{}]
	store *state.Store[types.NamespacedName, Driver, struct{}]
}

// New returns the PVC driver store.
func New() *Store {
	store := state.NewStore[types.NamespacedName, Driver, struct{}]()
	return &Store{Reader: store.Reader, store: store}
}

// Close stops the store.
func (p *Store) Close() { p.store.Close() }

// Feed feeds the PVC's CSI driver, which the PVC driver controller resolves from the PVC's PersistentVolume or
// StorageClass. "" is a PVC whose volume no driver limits, and is held, because Resolved makes it other than the zero
// object.
func (p *Store) Feed(pvc types.NamespacedName, driver string) {
	p.store.Feed(pvc, Driver{Driver: driver, Resolved: true})
}

// Drop drops the driver of a PVC that's gone: the feed of the zero Driver.
func (p *Store) Drop(pvc types.NamespacedName) {
	p.store.Feed(pvc, Driver{})
}

// Resolved returns whether cluster state holds the PVC's driver.
func (p *Store) Resolved(pvc types.NamespacedName) bool {
	_, ok := p.Get(pvc)
	return ok
}

// Driver returns the PVC's resolved driver, or "" for one the store doesn't hold.
func (p *Store) Driver(pvc types.NamespacedName) string {
	e, _ := p.Get(pvc)
	return e.Object.Driver
}
