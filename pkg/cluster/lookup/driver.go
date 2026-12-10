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

// Package lookup holds cluster state's typed reads of the kinds no store holds, which the scheduler reads by key or
// by namespace a few times a pass: Namespaces, Services, ReplicationControllers, ReplicaSets, StatefulSets,
// ResourceClaims, DeviceClasses, PersistentVolumes, StorageClasses and PersistentVolumeClaims, and the PodTemplates and
// workloads a CapacityBuffer resolves its pod shape from. Each read is the
// informer cache's, through the overlay client, so it holds no object of its own. See pkg/cluster/AGENTS.md.
package lookup

import (
	"context"

	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	csitranslation "k8s.io/csi-translation-lib"
	"k8s.io/csi-translation-lib/plugins"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// translator is a CSI Translator that translates in-tree plugin names to their out-of-tree CSI driver names
var translator = csitranslation.New()

// ResolveDriver resolves the storage driver name in the following order:
//  1. If the PV associated with the pod volume is using CSI.driver in its spec, then use that name
//  2. If the StorageClass associated with the PV has a Provisioner
func ResolveDriver(ctx context.Context, kubeClient client.Reader, pod *v1.Pod, volumeName string, pvc *v1.PersistentVolumeClaim, storageClassName string) (string, error) {
	// We can track the volume usage by the CSI Driver name which is pulled from the storage class for dynamic
	// volumes, or if it's bound/static we can pull the volume name
	if pvc.Spec.VolumeName != "" {
		driverName, err := driverFromVolume(ctx, kubeClient, pvc.Spec.VolumeName)
		if err != nil {
			return "", err
		}
		if driverName != "" {
			return driverName, nil
		}
		// The PVC is bound, but not to a volume managed by a CSI driver or a known in-tree equivalent. This PVC can be ignored for the purposes of volume limit tracking.
		return "", nil
	}

	// This can occur in two scenarios:
	//  1. The storage class was explicitly set to "" to disable dynamic provisioning
	//  2. The storage class was not set but the cluster doesn't have a default storage class
	// In either of these cases, a PV must have been previously bound to the PVC and has since been removed. We can
	// ignore this PVC while computing limits and continue.
	if storageClassName == "" {
		log.FromContext(ctx).WithValues("volume", volumeName, "Pod", klog.KObj(pod), "PersistentVolumeClaim", klog.KObj(pvc)).V(1).Info("failed tracking CSI volume limits for volume with unbound PVC, no storage class specified")
		return "", nil
	}

	driverName, err := driverFromSC(ctx, kubeClient, storageClassName)
	if err != nil {
		// There are two scenarios where a StorageClass may be defined but not found:
		//  1. The StorageClass was manually deleted and the finalizer removed
		//  2. The StorageClass never existed and was used to bind the PVC to an existing PV, but that PV was removed
		// In either of these cases, we should ignore the PVC while computing limits and continue.
		if errors.IsNotFound(err) {
			log.FromContext(ctx).WithValues("volume", volumeName, "Pod", klog.KObj(pod), "PersistentVolumeClaim", klog.KObj(pvc), "StorageClass", klog.KRef("", storageClassName)).V(1).Info("failed tracking CSI volume limits for volume with unbound PVC", "error", err)
			return "", nil
		}
		return "", err
	}
	return driverName, nil
}

// driverFromSC resolves the storage driver name by getting the Provisioner name from the StorageClass
func driverFromSC(ctx context.Context, kubeClient client.Reader, storageClassName string) (string, error) {
	var sc storagev1.StorageClass
	if err := kubeClient.Get(ctx, client.ObjectKey{Name: storageClassName}, &sc); err != nil {
		return "", err
	}
	// Check if the provisioner name is an in-tree plugin name
	if csiName, err := translator.GetCSINameFromInTreeName(sc.Provisioner); err == nil {
		return csiName, nil
	}
	return sc.Provisioner, nil
}

// driverFromVolume resolves the storage driver name by getting the CSI spec from inside the PersistentVolume
func driverFromVolume(ctx context.Context, kubeClient client.Reader, volumeName string) (string, error) {
	var pv v1.PersistentVolume
	if err := kubeClient.Get(ctx, client.ObjectKey{Name: volumeName}, &pv); err != nil {
		return "", err
	}
	if pv.Spec.CSI != nil {
		return pv.Spec.CSI.Driver, nil
	} else if pv.Spec.AWSElasticBlockStore != nil {
		return plugins.AWSEBSDriverName, nil
	}
	return "", nil
}
