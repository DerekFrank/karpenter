// Package operator is a stand-in for pkg/operator, whose WithControllers registers controllers.
package operator

import (
	"context"

	"github.com/awslabs/operatorpkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
)

type Operator struct{ Manager manager.Manager }

func (o *Operator) WithControllers(ctx context.Context, cs ...controller.Controller) *Operator {
	for _, c := range cs {
		_ = c.Register(ctx, o.Manager) // want `c.Register registers a controller: register it through cluster.State.RegisterControllers`
	}
	return o
}

// Publisher builds a hydrator outside pkg/cluster and pkg/test, which only cluster.State.Register may.
func Publisher(s *cluster.State) *cluster.Publisher {
	return s.PublisherOf() // want `s.PublisherOf builds Publisher, a hydrator`
}
