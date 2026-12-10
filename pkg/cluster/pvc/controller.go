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

package pvc

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"

	"time"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/lookup"
	"sigs.k8s.io/karpenter/pkg/operator/injection"

	utilscontroller "sigs.k8s.io/karpenter/pkg/utils/controller"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

const (
	minReconciles = 10
	maxReconciles = 3000
)

// Controller is the PVC driver feed, a hydrator: it resolves each PVC's CSI driver from its PersistentVolume or
// StorageClass and feeds it to cluster state. It reconciles a PVC on its own events, and on the events of a pod that
// mounts a PVC whose driver cluster state doesn't hold yet, for a PVC cluster state sees through a pod before its own
// event. State.RegisterHydrators registers it.
//
//storelint:hydrator
type Controller struct {
	kubeClient client.Reader
	pvcs       *Store
	// listed is set once Hydrate has resolved the initial list, which the startup gate waits for.
	listed *atomic.Bool
	// resolving serializes the resolves of one PVC, by its key's stripe, so that Hydrate's resolve of a PVC and a
	// worker's of the same PVC feed in the order they read it: a resolve that read the PVC before it was deleted never
	// feeds its driver after the one that saw it gone.
	resolving [64]sync.Mutex
}

// NewController returns the PVC driver feed of pvcs, which reads the PVCs, their PersistentVolumes and StorageClasses
// through kubeClient, and sets listed once it has resolved its initial list (Hydrate).
func NewController(kubeClient client.Reader, pvcs *Store, listed *atomic.Bool) *Controller {
	return &Controller{kubeClient: kubeClient, pvcs: pvcs, listed: listed}
}

func (c *Controller) Name() string {
	return "persistentvolumeclaim.driver"
}

func (c *Controller) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = injection.WithControllerName(ctx, c.Name())
	mu := c.stripe(req.NamespacedName)
	mu.Lock()
	defer mu.Unlock()
	pvc := &corev1.PersistentVolumeClaim{}
	if err := c.kubeClient.Get(ctx, req.NamespacedName, pvc); err != nil {
		// A PVC that's gone was deleted and its finalizer removed, so its volume no longer counts.
		if errors.IsNotFound(err) {
			c.pvcs.Feed(req.NamespacedName, Driver{})
		}
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	driver, err := lookup.ResolveDriver(ctx, c.kubeClient, nil, "", pvc, lo.FromPtr(pvc.Spec.StorageClassName))
	if err != nil {
		// A PVC's volume or StorageClass may not exist yet.
		if errors.IsNotFound(err) {
			return reconcile.Result{Requeue: true}, nil
		}
		return reconcile.Result{}, fmt.Errorf("tracking volume usage, %w", err)
	}
	// "" is a PVC whose volume no driver limits, and is held, because Resolved makes it other than the zero object.
	c.pvcs.Feed(req.NamespacedName, Driver{Driver: driver, VolumeName: pvc.Spec.VolumeName,
		StorageClassName: lo.FromPtr(pvc.Spec.StorageClassName), Resolved: true})
	return reconcile.Result{}, nil
}

// stripe returns the mutex that serializes the resolves of the PVC key names.
func (c *Controller) stripe(key types.NamespacedName) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key.Namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(key.Name))
	return &c.resolving[h.Sum32()%uint32(len(c.resolving))]
}

// Hydrate resolves the driver of every PVC the cache holds once it has synced, then sets listed: the
// initial list the startup gate waits for. A PVC whose driver can't be resolved yet, such as one whose
// StorageClass doesn't exist, is left for its reconcile to retry, and doesn't hold the gate.
func (c *Controller) Hydrate(ctx context.Context) error {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := c.kubeClient.List(ctx, pvcs); err != nil {
		return fmt.Errorf("listing persistentvolumeclaims, %w", err)
	}
	for i := range pvcs.Items {
		if _, err := c.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pvcs.Items[i])}); err != nil {
			log.FromContext(ctx).Error(err, "resolving the CSI driver of a PVC in the initial list", "PersistentVolumeClaim", klog.KObj(&pvcs.Items[i]))
		}
	}
	c.listed.Store(true)
	return nil
}

// hydrate runs Hydrate once the manager's caches have synced, retrying a failed list until ctx is done.
func (c *Controller) hydrate(m manager.Manager) manager.RunnableFunc {
	return func(ctx context.Context) error {
		if !m.GetCache().WaitForCacheSync(ctx) {
			return nil
		}
		return wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
			if err := c.Hydrate(ctx); err != nil {
				log.FromContext(ctx).Error(err, "hydrating the PVC drivers")
				return false, nil
			}
			return true, nil
		})
	}
}

func (c *Controller) Register(ctx context.Context, m manager.Manager) error {
	if err := m.Add(c.hydrate(m)); err != nil {
		return fmt.Errorf("adding the PVC drivers' initial list, %w", err)
	}
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		For(&corev1.PersistentVolumeClaim{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			return c.unresolved(o.(*corev1.Pod))
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: utilscontroller.LinearScaleReconciles(utilscontroller.CPUCount(ctx), minReconciles, maxReconciles)}).
		Complete(c)
}

// unresolved returns the PVCs the pod mounts whose drivers cluster state doesn't hold.
func (c *Controller) unresolved(pod *corev1.Pod) []reconcile.Request {
	var requests []reconcile.Request
	for _, volume := range pod.Spec.Volumes {
		name := volumeutil.PersistentVolumeClaimName(pod, volume)
		if key := (types.NamespacedName{Namespace: pod.Namespace, Name: name}); name != "" && !Resolved(c.pvcs.Reader, key) {
			requests = append(requests, reconcile.Request{NamespacedName: key})
		}
	}
	return requests
}
