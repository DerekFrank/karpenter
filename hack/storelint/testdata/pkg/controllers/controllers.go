// Package controllers registers the controllers through cluster.State.RegisterControllers.
package controllers

import (
	"context"

	"github.com/awslabs/operatorpkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
)

func Register(ctx context.Context, m manager.Manager, s *cluster.State) error {
	p := disruption.Claim(s)
	cs := []controller.Controller{p}
	return s.RegisterControllers(ctx, m, cs...)
}

// Wire is the wiring, which may hold a client that reads, and ask the manager for one, to hand out the writer.
func Wire(m manager.Manager, kubeClient client.Client) client.Writer {
	_ = m.GetClient()
	return kubeClient
}
