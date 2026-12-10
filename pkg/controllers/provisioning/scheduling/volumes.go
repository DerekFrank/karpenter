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
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

// volumesOf returns the volumes the pod mounts if it schedules, by CSI driver: the PVCs whose drivers cluster state has
// resolved onto the pod's entry (pod.Derived.Volumes), read without I/O. A PVC the PVC driver feed hasn't resolved
// yet, or a pod the pod store doesn't hold at its UID, such as a CapacityBuffer's virtual pod, is resolved through the
// lookup as the feed resolves it: a PVC that's gone was deleted and its finalizer removed, and counts no volume, and a
// PersistentVolume or StorageClass that can't be read fails the pod for this pass.
func (s *Scheduler) volumesOf(ctx context.Context, pod *corev1.Pod) (scheduling.Volumes, error) {
	volumes := scheduling.Volumes{}
	// The pod's entry is read once, for its first PVC, and only for a pod that mounts one.
	var entry clusterpod.Entry
	var read, held bool
	for _, volume := range pod.Spec.Volumes {
		name := volumeutil.PersistentVolumeClaimName(pod, volume)
		// Not all volume types have PVCs, e.g. emptyDir, hostPath, etc.
		if name == "" {
			continue
		}
		if !read {
			read = true
			entry, held = s.topology.pods.Get(client.ObjectKeyFromObject(pod), client.UnsafeDisableDeepCopy)
			held = held && entry.Object.UID == pod.UID
		}
		claim := types.NamespacedName{Namespace: pod.Namespace, Name: name}
		if held {
			if driver, ok := entry.Derived.Volumes.Get(claim); ok {
				if driver.Driver != "" {
					volumes.Add(driver.Driver, claim.String())
				}
				continue
			}
		}
		driver, err := s.resolveDriver(ctx, pod, volume, claim)
		if err != nil {
			return nil, err
		}
		// might be a non-CSI driver, something we don't currently handle
		if driver != "" {
			volumes.Add(driver, claim.String())
		}
	}
	return volumes, nil
}

// resolveDriver resolves the CSI driver of the pod's volume's PVC, claim, through the lookup: "" for a PVC that's gone,
// or whose volume no driver limits.
func (s *Scheduler) resolveDriver(ctx context.Context, pod *corev1.Pod, volume corev1.Volume, claim types.NamespacedName) (string, error) {
	pvc, err := s.lookup.PersistentVolumeClaim(ctx, claim)
	if err != nil {
		// If the PVC is not found it was manually deleted and its finalizer removed. We should ignore this volume when
		// computing limits, otherwise Karpenter may never be able to update its cluster state.
		if errors.IsNotFound(err) {
			log.FromContext(ctx).WithValues("Pod", klog.KObj(pod), "volume", volume.Name).Error(err, "failed tracking CSI volume limits for volume")
			return "", nil
		}
		return "", fmt.Errorf("failed updating volume limits, %w", err)
	}
	return s.lookup.Driver(ctx, pod, volume.Name, pvc)
}
