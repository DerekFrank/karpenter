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

package test

import (
	"context"
	"fmt"

	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// UnstartedManager returns a manager over cfg that's never started, for registering controllers, whose sources aren't
// started, as the operator registers them before it starts its manager.
func UnstartedManager(cfg *rest.Config) (manager.Manager, error) {
	return controllerruntime.NewManager(cfg, controllerruntime.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
}

// RegisterUnstarted registers each of cs, so that each claims the holds it writes, on an UnstartedManager over a
// rest.Config no API server answers, for a benchmark or a spec without a test environment that drives a writer
// without a running manager: Register only builds controllers, whose sources aren't started, so nothing dials it.
// Register each writer once per cluster state: a field's holds have one claimant.
func RegisterUnstarted(ctx context.Context, cs ...interface {
	Register(context.Context, manager.Manager) error
}) error {
	m, err := UnstartedManager(&rest.Config{Host: "https://127.0.0.1:1"})
	if err != nil {
		return fmt.Errorf("building a manager, %w", err)
	}
	for _, c := range cs {
		if err := c.Register(ctx, m); err != nil {
			return fmt.Errorf("registering %T, %w", c, err)
		}
	}
	return nil
}
