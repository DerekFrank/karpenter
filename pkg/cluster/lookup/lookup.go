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

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/utils/apps"
)

// Lookup reads the kinds no store holds, by key, by namespace or by label selector, through the client.Reader New
// was given. An object a method returns read-only is the informer's own: a reader that writes one writes a DeepCopy.
type Lookup struct {
	reader client.Reader
}

// New returns the Lookup that reads through reader, the overlay client cluster.New is given.
func New(reader client.Reader) *Lookup { return &Lookup{reader: reader} }

// Namespaces returns the names of the Namespaces selector selects.
func (l *Lookup) Namespaces(ctx context.Context, selector labels.Selector) ([]string, error) {
	namespaces := &corev1.NamespaceList{}
	if err := l.reader.List(ctx, namespaces, client.MatchingLabelsSelector{Selector: selector}, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(namespaces.Items))
	for i := range namespaces.Items {
		names = append(names, namespaces.Items[i].Name)
	}
	return names, nil
}

// Services returns the namespace's Services, read-only.
func (l *Lookup) Services(ctx context.Context, namespace string) ([]corev1.Service, error) {
	services := &corev1.ServiceList{}
	if err := l.reader.List(ctx, services, client.InNamespace(namespace), client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	return services.Items, nil
}

// ReplicationController returns the ReplicationController, read-only.
func (l *Lookup) ReplicationController(ctx context.Context, key types.NamespacedName) (*corev1.ReplicationController, error) {
	return get(ctx, l.reader, key, &corev1.ReplicationController{}, client.UnsafeDisableDeepCopy)
}

// ReplicaSet returns the ReplicaSet, read-only.
func (l *Lookup) ReplicaSet(ctx context.Context, key types.NamespacedName) (*appsv1.ReplicaSet, error) {
	return get(ctx, l.reader, key, &appsv1.ReplicaSet{}, client.UnsafeDisableDeepCopy)
}

// StatefulSet returns the StatefulSet, read-only.
func (l *Lookup) StatefulSet(ctx context.Context, key types.NamespacedName) (*appsv1.StatefulSet, error) {
	return get(ctx, l.reader, key, &appsv1.StatefulSet{}, client.UnsafeDisableDeepCopy)
}

// ResourceClaim returns a copy of the ResourceClaim.
func (l *Lookup) ResourceClaim(ctx context.Context, key types.NamespacedName) (*resourcev1.ResourceClaim, error) {
	return get(ctx, l.reader, key, &resourcev1.ResourceClaim{})
}

// DeviceClass returns a copy of the DeviceClass.
func (l *Lookup) DeviceClass(ctx context.Context, name string) (*resourcev1.DeviceClass, error) {
	return get(ctx, l.reader, types.NamespacedName{Name: name}, &resourcev1.DeviceClass{})
}

// PersistentVolumeClaim returns a copy of the PersistentVolumeClaim.
func (l *Lookup) PersistentVolumeClaim(ctx context.Context, key types.NamespacedName) (*corev1.PersistentVolumeClaim, error) {
	return get(ctx, l.reader, key, &corev1.PersistentVolumeClaim{})
}

// PersistentVolume returns a copy of the PersistentVolume.
func (l *Lookup) PersistentVolume(ctx context.Context, name string) (*corev1.PersistentVolume, error) {
	return get(ctx, l.reader, types.NamespacedName{Name: name}, &corev1.PersistentVolume{})
}

// StorageClass returns a copy of the StorageClass.
func (l *Lookup) StorageClass(ctx context.Context, name string) (*storagev1.StorageClass, error) {
	return get(ctx, l.reader, types.NamespacedName{Name: name}, &storagev1.StorageClass{})
}

// CapacityBuffer resolves the buffer's pod shape from the PodTemplate or the workload its spec names
// (apps.ResolveCapacityBuffer).
func (l *Lookup) CapacityBuffer(ctx context.Context, cb *autoscalingv1beta1.CapacityBuffer) (*apps.BufferResolution, error) {
	return apps.ResolveCapacityBuffer(ctx, l.reader, cb)
}

// Driver resolves the CSI driver of the pod's volume's PVC from its PersistentVolume or StorageClass, as the PVC
// driver feed does (scheduling.ResolveDriver): "" for a volume no driver limits.
func (l *Lookup) Driver(ctx context.Context, pod *corev1.Pod, volumeName string, pvc *corev1.PersistentVolumeClaim) (string, error) {
	return scheduling.ResolveDriver(ctx, l.reader, pod, volumeName, pvc, lo.FromPtr(pvc.Spec.StorageClassName))
}

func get[T client.Object](ctx context.Context, reader client.Reader, key types.NamespacedName, obj T, opts ...client.GetOption) (T, error) {
	if err := reader.Get(ctx, key, obj, opts...); err != nil {
		return obj, err
	}
	return obj, nil
}
