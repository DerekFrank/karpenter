// Package controllers registers the controllers, through cluster.State.RegisterControllers and otherwise, and imports
// two packages that claim the Usage field's holds.
package controllers // want `sigs.k8s.io/karpenter/pkg/cluster/nodeclaim.Fields.Usage's Holds is claimed by more than one package, sigs.k8s.io/karpenter/pkg/controllers/a \(.*\), sigs.k8s.io/karpenter/pkg/controllers/b \(.*\)`

import (
	"context"

	"github.com/awslabs/operatorpkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/a"
	"sigs.k8s.io/karpenter/pkg/controllers/b"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/operator"
)

func Register(ctx context.Context, m manager.Manager, s *cluster.State, op *operator.Operator) error {
	a.Claim(s)
	b.Claim(s)
	p := disruption.Claim(s)
	_ = p.Register(ctx, m) // want `p.Register registers a controller: register it through cluster.State.RegisterControllers`
	cs := []controller.Controller{p}
	_ = cs[0].Register(ctx, m) // want `cs\[0\].Register registers a controller`
	op.WithControllers(ctx, p) // want `op.WithControllers registers controllers`
	return s.RegisterControllers(ctx, m, cs...)
}

// Wire is the wiring, which may hold a client that reads, and ask the manager for one, to hand out the writer.
func Wire(m manager.Manager, kubeClient client.Client) client.Writer {
	_ = m.GetClient()
	return kubeClient
}
