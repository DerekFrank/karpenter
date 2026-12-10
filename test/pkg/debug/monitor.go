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

package debug

import (
	"context"
	"sync"

	"github.com/awslabs/operatorpkg/state"
	"github.com/samber/lo"
	"k8s.io/client-go/rest"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type Monitor struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mgr    manager.Manager
}

func New(ctx context.Context, config *rest.Config, kubeClient client.Client) *Monitor {
	log.SetLogger(log.FromContext(ctx))
	mgr := lo.Must(controllerruntime.NewManager(config, controllerruntime.Options{
		Metrics: server.Options{
			BindAddress: "0",
		},
	}))
	// The debug controllers log what the API server holds, and read no cluster state, so they register with the
	// monitor's own manager through a gate that waits on nothing, which opens at once.
	lo.Must0(state.NewGate().Register(ctx, mgr, NewNodeClaimController(kubeClient), NewNodeController(kubeClient),
		NewPodController(kubeClient)), "failed to register controllers")
	ctx, cancel := context.WithCancel(ctx) // this context is only meant for monitor start/stop
	return &Monitor{
		ctx:    ctx,
		cancel: cancel,
		mgr:    mgr,
	}
}

// MustStart starts the debug monitor
func (m *Monitor) MustStart() {
	m.wg.Go(func() {
		lo.Must0(m.mgr.Start(m.ctx))
	})
}

// Stop stops the monitor
func (m *Monitor) Stop() {
	m.cancel()
	m.wg.Wait()
}
