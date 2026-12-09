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
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/controller"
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
)

// hydration is the startup gate: done closes once the state is hydrated.
type hydration struct {
	done chan struct{}
	// add adds the gate's poll to the first manager RegisterControllers registers controllers with.
	add sync.Once
}

func newHydration() *hydration { return &hydration{done: make(chan struct{})} }

// Hydrated returns whether the state is hydrated, as the gate RegisterControllers holds the controllers behind waits
// for: every store, and every DerivedField into it, has applied what its sources held (Synced); the instance type feed
// has published every NodeClass's instance types for its current generation; and, with the NodeOverlay feature gate,
// the NodeOverlay evaluation has matched the overlays against the published instance types of every NodeClass a
// NodePool references.
func (s State) Hydrated() bool { return s.unhydrated() == "" }

// unhydrated returns what the state is still hydrating, the first part of it in dependency order, or "" once it's
// hydrated (Hydrated).
func (s State) unhydrated() string {
	stores := []struct {
		name   string
		synced func() bool
	}{
		{"Pods", s.Pods.Synced},
		{"PVCs", s.PVCs.Synced},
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
	for _, st := range stores {
		if !st.synced() {
			return fmt.Sprintf("store %s", st.name)
		}
	}
	for ref, e := range nodeclass.List(s.NodeClasses) {
		if !nodeclass.Published(e) {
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
		// A NodePool's NodeClass that doesn't exist has nothing to evaluate.
		if e, ok := nodeclass.Get(s.NodeClasses, ref, client.UnsafeDisableDeepCopy); ok && !instancetype.Evaluated(s.InstanceTypes, e) {
			return fmt.Sprintf("NodeOverlays of %s %s", ref.Kind, ref.Name)
		}
	}
	return ""
}

// startHydration polls the state until it's hydrated, logging what it's waiting on, then opens the gate. It's the
// runnable RegisterControllers adds once, which runs, as the stores do, once the manager is elected leader.
func (s State) startHydration(ctx context.Context) error {
	h := s.hydration
	started := time.Now()
	poll := time.NewTicker(hydrationPoll)
	defer poll.Stop()
	var logged time.Time
	for {
		pending := s.unhydrated()
		if pending == "" {
			close(h.done)
			log.FromContext(ctx).WithValues("duration", time.Since(started).String()).Info("cluster state hydrated, starting controllers")
			return nil
		}
		if time.Since(logged) >= hydrationLog {
			logged = time.Now()
			log.FromContext(ctx).WithValues("waiting-on", pending).Info("waiting for cluster state to hydrate before starting controllers")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
		}
	}
}

// RegisterControllers registers controllers with m, each holding its Start until the state is hydrated (Hydrated): it
// is the one way a controller of pkg/controllers is registered, so that none acts on state that is still filling. The
// gate is one for every controller, and opens once: a part of the state that never hydrates, such as a store whose
// informer never syncs or a NodeClass the provider never reports instance types for, holds every controller, and the
// gate logs which it's waiting on. Hydrators, which fill the state, aren't among controllers: Register registers them,
// each waiting only on what it reads. Register s's stores with Register too.
func (s State) RegisterControllers(ctx context.Context, m manager.Manager, controllers ...controller.Controller) error {
	h := s.hydration
	var err error
	h.add.Do(func() { err = m.Add(manager.RunnableFunc(s.startHydration)) })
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
