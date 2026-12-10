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
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/controller"
	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

const (
	// hydrationPoll is how often the gate checks whether the state is hydrated.
	hydrationPoll = 50 * time.Millisecond
	// hydrationLog is how often the gate logs what it's still waiting on.
	hydrationLog = 10 * time.Second
	// defaultCacheSyncTimeout is controller-runtime's CacheSyncTimeout for a manager that sets none, which bounds the
	// gate's wait for the stores as it bounds a controller's for its sources.
	defaultCacheSyncTimeout = 2 * time.Minute
)

// hydration is the startup gate: done closes once the state is hydrated.
type hydration struct {
	done chan struct{}
	// add adds the gate's poll to the first manager RegisterControllers registers controllers with.
	add sync.Once
}

func newHydration() *hydration { return &hydration{done: make(chan struct{})} }

// Hydrated returns whether the state is hydrated, as the gate RegisterControllers holds the controllers behind waits
// for: every store, and every DerivedField into it, has applied what its sources held (Synced), the PVC driver feed has
// resolved its initial list, without --ignore-dra-requests the device allocation feed has seeded the Devices from every
// ResourceClaim, and, with the PredictionEnabled feature gate and WithPredictions, a prediction source has hydrated the
// prediction store (Unsynced); the instance type feed has finished its first attempt at every NodeClass's
// current generation, whether it published or failed, so that one broken NodeClass doesn't hold every controller; and,
// with the NodeOverlay feature gate, the NodeOverlay evaluation has matched the overlays against the instance types
// of every published NodeClass a NodePool references (Unfed).
func (s State) Hydrated() bool { return s.Unsynced() == "" && s.Unfed() == "" }

// Unsynced returns the first store, in dependency order, that hasn't synced, as Hydrated waits for, or "" once all
// have: the part of the gate that fails the manager after its CacheSyncTimeout, as an informer that never syncs does.
func (s State) Unsynced() string {
	stores := []struct {
		name   string
		synced func() bool
	}{
		{"Pods", s.Pods.Synced},
		{"PVCs", func() bool { return s.pvcsListed.Load() && s.PVCs.Synced() }},
		{"CSINodes", s.csiNodes.Synced},
		{"DaemonSets", s.DaemonSets.Synced},
		{"Nodes", s.Nodes.Synced},
		{"NodeClasses", func() bool { return nodeclass.Synced(s.NodeClasses) }},
		{"NodeOverlays", s.NodeOverlays.Synced},
		{"InstanceTypes", s.InstanceTypes.InstanceTypes.Synced},
		{"Offerings", s.InstanceTypes.Offerings.Synced},
		{"NodeClaims", s.NodeClaims.Synced},
		{"Cluster", s.Cluster.Synced},
		{"NodePools", s.NodePools.Synced},
		{"CapacityQuotas", s.CapacityQuotas.Synced},
	}
	if s.allocatesDevices {
		stores = append(stores, struct {
			name   string
			synced func() bool
		}{"DeviceAllocations", s.Devices.Hydrated})
	}
	if s.predictions != nil {
		stores = append(stores, struct {
			name   string
			synced func() bool
		}{"Predictions", s.predictions.Hydrated})
	}
	for _, st := range stores {
		if !st.synced() {
			return st.name
		}
	}
	return ""
}

// Unfed returns the first NodeClass the instance type feed, or the NodeOverlay evaluation, hasn't caught up with, as
// Hydrated waits for, or "" once it has every one: the part of the gate with no timeout, since the feed asks the cloud
// provider, which may be down.
func (s State) Unfed() string {
	for ref, e := range nodeclass.List(s.NodeClasses) {
		if nodeclass.FeedStatusOf(e, true) == nodeclass.FeedPending {
			return fmt.Sprintf("instance types of %s %s", ref.Kind, ref.Name)
		}
	}
	if !s.followsOverlays {
		return ""
	}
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

// hydrate polls the state until it's hydrated, logging what it's waiting on, then opens the gate. It's the runnable
// RegisterControllers adds once, which runs, as the stores do, once the manager is elected leader. It fails, failing
// the manager, once a store hasn't synced within timeout from its start, as a controller whose source never syncs
// does; it waits on the NodeClasses for as long as it takes.
func (s State) hydrate(timeout time.Duration) manager.RunnableFunc {
	return func(ctx context.Context) error {
		started := time.Now()
		poll := time.NewTicker(hydrationPoll)
		defer poll.Stop()
		var logged time.Time
		// stage is what the gate last logged waiting on, by its kind: a store, or the instance types or NodeOverlays of
		// some NodeClass, and storesSynced how long the stores took, so that the log says where the gate spent its time.
		var stage string
		var storesSynced time.Duration
		synced := false
		for {
			store := ""
			if !synced {
				store = s.Unsynced()
				synced = store == ""
				if synced {
					storesSynced = time.Since(started)
				}
			}
			if !synced && time.Since(started) >= timeout {
				return serrors.Wrap(fmt.Errorf("cluster state didn't sync, timed out"), "store", store, "timeout", timeout.String())
			}
			pending := lo.Ternary(synced, s.Unfed(), "store "+store)
			if pending == "" {
				close(s.hydration.done)
				log.FromContext(ctx).WithValues("duration", time.Since(started).String(), "stores-synced-after", storesSynced.String()).
					Info("cluster state hydrated, starting controllers")
				return nil
			}
			if next := hydrationStage(pending); next != stage || time.Since(logged) >= hydrationLog {
				stage, logged = next, time.Now()
				log.FromContext(ctx).WithValues("waiting-on", pending, "elapsed", time.Since(started).String()).
					Info("waiting for cluster state to hydrate before starting controllers")
			}
			select {
			case <-ctx.Done():
				return nil
			case <-poll.C:
			}
		}
	}
}

// hydrationStage is the kind of what the gate waits on, pending as Unsynced and Unfed name it: the store, or what of
// a NodeClass the gate waits on, without the NodeClass, so that the gate logs once per stage rather than per NodeClass.
func hydrationStage(pending string) string {
	if strings.HasPrefix(pending, "store ") {
		return pending
	}
	stage, _, _ := strings.Cut(pending, " of ")
	return stage
}

// RegisterControllers registers controllers with m, each holding its Start until the state is hydrated (Hydrated): it
// is the one way a controller of pkg/controllers is registered, so that none acts on state that is still filling. The
// gate is one for every controller, and opens once. A store that doesn't sync within m's CacheSyncTimeout fails the
// manager with an error naming it, as a controller's source that never syncs does; a NodeClass the feed hasn't
// attempted yet, such as while the cloud provider is down, holds every controller for as long as it takes, and the
// gate logs which it's waiting on. Hydrators, which fill the state, aren't among controllers: Register registers them,
// each waiting only on what it reads. Register s's stores with Register too.
func (s State) RegisterControllers(ctx context.Context, m manager.Manager, controllers ...controller.Controller) error {
	h := s.hydration
	timeout := m.GetControllerOptions().CacheSyncTimeout
	if timeout == 0 {
		timeout = defaultCacheSyncTimeout
	}
	var err error
	h.add.Do(func() { err = m.Add(s.hydrate(timeout)) })
	if err != nil {
		return fmt.Errorf("adding the cluster state hydration gate, %w", err)
	}
	gated := gatedManager{Manager: m, done: h.done}
	for _, c := range controllers {
		if err := c.Register(ctx, gated); err != nil {
			return fmt.Errorf("registering %T, %w", c, err)
		}
	}
	return nil
}

// gatedManager is a manager whose runnables, a controller's, start once done is closed.
type gatedManager struct {
	manager.Manager
	done <-chan struct{}
}

// Add adds r to the manager, held until the gate opens. It keeps the group r runs in: leader-elected or not, and its
// warmup, which starts its sources early, ungated.
func (g gatedManager) Add(r manager.Runnable) error {
	gated := gatedRunnable{runnable: r, done: g.done}
	if w, ok := r.(warmupRunnable); ok {
		return g.Manager.Add(gatedWarmupRunnable{gatedRunnable: gated, warmup: w})
	}
	return g.Manager.Add(gated)
}

// warmupRunnable is a runnable controller-runtime warms up before leader election, as its manager's warmup group does.
type warmupRunnable interface {
	Warmup(context.Context) error
}

// gatedRunnable is a runnable that starts once done is closed, or never, if ctx is done first.
type gatedRunnable struct {
	runnable manager.Runnable
	done     <-chan struct{}
}

func (g gatedRunnable) Start(ctx context.Context) error {
	select {
	case <-g.done:
	case <-ctx.Done():
		return nil
	}
	return g.runnable.Start(ctx)
}

// NeedLeaderElection is the runnable's, and true for one that doesn't say, as the manager reads a runnable that doesn't.
func (g gatedRunnable) NeedLeaderElection() bool {
	if le, ok := g.runnable.(manager.LeaderElectionRunnable); ok {
		return le.NeedLeaderElection()
	}
	return true
}

type gatedWarmupRunnable struct {
	gatedRunnable
	warmup warmupRunnable
}

func (g gatedWarmupRunnable) Warmup(ctx context.Context) error { return g.warmup.Warmup(ctx) }
