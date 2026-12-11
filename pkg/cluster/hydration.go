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

package cluster

import (
	"context"
	"fmt"

	"github.com/awslabs/operatorpkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

// await joins the gate with what fills the state from outside the stores' sources, after every store New built, so
// the gate checks each once the stores have synced: the PVC driver feed's initial list, without --ignore-dra-requests
// the device allocation feed's seed, with the PredictionEnabled feature gate the prediction store's hydration, the
// instance type feed's first attempt at every NodeClass, and, with the NodeOverlay feature gate, the NodeOverlay
// evaluation of every published NodeClass a NodePool references.
func (s State) await() {
	s.gate.Await("PVCs", pendingUntil("PVCs", func() bool { return s.pvcsListed.Load() && s.PVCs.Synced() }))
	if s.allocatesDevices {
		s.gate.Await("DeviceAllocations", pendingUntil("DeviceAllocations", s.Devices.Hydrated))
	}
	if s.predictions != nil {
		s.gate.Await("Predictions", pendingUntil("Predictions", s.predictions.Hydrated))
	}
	s.gate.Await("InstanceTypes", s.unfed)
	if s.followsOverlays {
		s.gate.Await("NodeOverlays", s.unevaluated)
	}
}

// pendingUntil returns a gate hook that waits on name until hydrated returns true.
func pendingUntil(name string, hydrated func() bool) func() string {
	return func() string {
		if hydrated() {
			return ""
		}
		return name
	}
}

// unfed returns the first NodeClass the instance type feed hasn't attempted at its current generation, or "" once it
// has attempted every one, whether it published or failed, so that one broken NodeClass doesn't hold every controller.
func (s State) unfed() string {
	for ref, e := range nodeclass.List(s.NodeClasses) {
		if nodeclass.FeedStatusOf(e, true) == nodeclass.FeedPending {
			return fmt.Sprintf("instance types of %s %s", ref.Kind, ref.Name)
		}
	}
	return ""
}

// unevaluated returns the first NodeClass a NodePool references whose published instance types the NodeOverlay
// evaluation hasn't matched the overlays against, or "" once it has every one.
func (s State) unevaluated() string {
	referenced := map[v1.NodeClassReference]bool{}
	for _, e := range s.NodePools.List(client.UnsafeDisableDeepCopy) {
		if ref := e.Object.Spec.Template.Spec.NodeClassRef; ref != nil {
			referenced[*ref] = true
		}
	}
	for ref := range referenced {
		// A NodePool's NodeClass that doesn't exist, or whose instance types the feed failed to publish, has nothing to
		// evaluate.
		if e, ok := nodeclass.Get(s.NodeClasses, ref, client.UnsafeDisableDeepCopy); ok && nodeclass.Published(e) && !instancetype.Evaluated(s.InstanceTypes, e) {
			return fmt.Sprintf("NodeOverlays of %s %s", ref.Kind, ref.Name)
		}
	}
	return ""
}

// RegisterControllers registers controllers with m through the state's gate, each holding its Start until the state is
// hydrated: it is the one way a controller of pkg/controllers is registered, so that none acts on state that is still
// filling. The gate is one for every controller, and opens once every store New built has synced and every hook await
// joined is hydrated. Hydration is bounded by m's CacheSyncTimeout: a store or hook that isn't hydrated within it, such
// as a NodeClass the instance type feed can't attempt while the cloud provider is down, fails the manager with an error
// naming it, and the gate logs what it's waiting on meanwhile. Hydrators, which fill the state, aren't among
// controllers: RegisterHydrators registers them, each waiting only on what it reads.
func (s State) RegisterControllers(ctx context.Context, m manager.Manager, controllers ...controller.Controller) error {
	return s.gate.Register(ctx, m, controllers...)
}

// Hydrated returns whether the state's gate is open: every store New built has synced and every hook await joined was
// hydrated at once. It's one-way, as the gate is, so a metric reads it as whether the state has hydrated since the
// replica started.
func (s State) Hydrated() bool { return s.gate.Hydrated() }
