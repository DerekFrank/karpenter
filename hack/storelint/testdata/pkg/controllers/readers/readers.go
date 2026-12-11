// Package readers holds a controller that holds what reads the API server, which only pkg/cluster, pkg/operator and
// the wiring may.
package readers

import (
	"context"

	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// writer is what a controller writes through: it reads nothing.
type writer interface {
	client.Writer
	client.StatusClient
	client.SubResourceClientConstructor
}

// lister is a narrow reader of the controller's own, which reads the API server all the same.
type lister interface {
	List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error
}

type Controller struct {
	kube    writer
	reads   client.Client       // want `client.Client reads the API server`
	cache   cache.Cache         // want `cache.Cache reads the API server`
	indexer client.FieldIndexer // want `client.FieldIndexer reads the API server`
	lister  lister              // want `lister reads the API server`
}

func NewController(kube writer, r client.Reader) *Controller { // want `client.Reader reads the API server`
	var c client.Client // want `client.Client reads the API server`
	_ = c
	return &Controller{kube: kube}
}

// Deprecated: a helper kept for the providers that still call it, which goes when they stop.
func Deprecated(c client.Client) {}

func (c *Controller) Reconcile(context.Context, reconcile.Request) (reconcile.Result, error) {
	return reconcile.Result{}, nil
}

// Register wakes the controller from a store's Source.
func (c *Controller) Register(_ context.Context, m manager.Manager, src source.SyncingSource) error {
	return controllerruntime.NewControllerManagedBy(m).WatchesRawSource(src).Complete(c)
}
