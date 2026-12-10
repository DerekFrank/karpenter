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

package scheduling

import (
	"fmt"

	"github.com/awslabs/operatorpkg/serrors"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

//go:generate go tool -modfile=../../go.tools.mod controller-gen object:headerFile="../../hack/boilerplate.go.txt" paths="."

// NewVolumeLimitExceededError wraps the given error with structured details about the driver whose
// volume limit would be exceeded.
func NewVolumeLimitExceededError(err error, provisioner string, volumeCount int, limit int) error {
	return serrors.Wrap(err, "provisioner", provisioner, "volume-count", volumeCount, "volume-limit", limit)
}

// +k8s:deepcopy-gen=true
type Volumes map[string]sets.Set[string]

func (u Volumes) Add(provisioner string, pvcID string) {
	existing, ok := u[provisioner]
	if !ok {
		existing = sets.New[string]()
		u[provisioner] = existing
	}
	existing.Insert(pvcID)
}

func (u Volumes) Union(vol Volumes) Volumes {
	cp := Volumes{}
	for k, v := range u {
		cp[k] = sets.New(sets.List(v)...)
	}
	for k, v := range vol {
		existing, ok := cp[k]
		if !ok {
			existing = sets.New[string]()
			cp[k] = existing
		}
		existing.Insert(sets.List(v)...)
	}
	return cp
}

func (u Volumes) Insert(volumes Volumes) {
	for k, v := range volumes {
		existing, ok := u[k]
		if !ok {
			existing = sets.New[string]()
			u[k] = existing
		}
		existing.Insert(sets.List(v)...)
	}
}

// VolumeUsage tracks volume limits on a per node basis.  The number of volumes that can be mounted varies by instance
// type. We need to be aware and track the mounted volume usage to inform our awareness of which pods can schedule to
// which nodes.
// +k8s:deepcopy-gen=true
type VolumeUsage struct {
	// volumes are the volumes of every pod: those Inserted without a pod, in existing, and those of podVolumes.
	volumes          Volumes
	existing         Volumes
	podVolumes       map[types.NamespacedName]Volumes
	limits           map[string]int
	publishedDrivers sets.Set[string]
}

func NewVolumeUsage() *VolumeUsage {
	return &VolumeUsage{
		volumes:          Volumes{},
		podVolumes:       map[types.NamespacedName]Volumes{},
		limits:           map[string]int{},
		publishedDrivers: sets.New[string](),
	}
}

func (v *VolumeUsage) ExceedsLimits(vols Volumes) error {
	for k, volumes := range v.volumes.Union(vols) {
		if limit, hasLimit := v.limits[k]; hasLimit && len(volumes) > limit {
			return NewVolumeLimitExceededError(fmt.Errorf("would exceed volume limit"), k, len(volumes), limit)
		}
	}
	return nil
}

func (v *VolumeUsage) AddLimit(storageDriver string, value int) {
	v.publishedDrivers.Insert(storageDriver)
	v.limits[storageDriver] = value
}

func (v *VolumeUsage) AddUnbounded(storageDriver string) {
	v.publishedDrivers.Insert(storageDriver)
	delete(v.limits, storageDriver)
}

func (v *VolumeUsage) AddFallbackLimit(storageDriver string, value int) {
	if !v.publishedDrivers.Has(storageDriver) {
		v.limits[storageDriver] = value
	}
}

func (v *VolumeUsage) Add(pod *v1.Pod, volumes Volumes) {
	v.podVolumes[client.ObjectKeyFromObject(pod)] = volumes
	v.volumes = v.volumes.Union(volumes)
}

// Insert adds volumes that pods already on the node mount, which DeletePod keeps.
func (v *VolumeUsage) Insert(volumes Volumes) {
	if v.existing == nil {
		v.existing = Volumes{}
	}
	v.existing.Insert(volumes)
	v.volumes.Insert(volumes)
}

func (v *VolumeUsage) DeletePod(key types.NamespacedName) {
	delete(v.podVolumes, key)
	// volume names could be duplicated, so we re-create our volumes
	v.volumes = v.existing.Union(nil)
	for _, c := range v.podVolumes {
		v.volumes.Insert(c)
	}
}
