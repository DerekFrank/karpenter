// Package operator is a stand-in for pkg/operator, whose WithControllers registers controllers.
package operator

import (
	"context"

	"github.com/awslabs/operatorpkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

type Operator struct{ Manager manager.Manager }

func (o *Operator) WithControllers(ctx context.Context, cs ...controller.Controller) *Operator {
	for _, c := range cs {
		_ = c.Register(ctx, o.Manager) // want `c.Register registers a controller: register it through cluster.State.RegisterControllers`
	}
	return o
}
