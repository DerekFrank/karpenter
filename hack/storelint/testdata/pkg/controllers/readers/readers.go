// Package readers holds a controller that holds what reads the API server, which only pkg/cluster, pkg/operator and
// the wiring may, asks a manager for it, and watches kinds through the manager's informers.
package readers

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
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

// Register asks the manager for what reads the API server, and watches kinds through its informers.
func (c *Controller) Register(_ context.Context, m manager.Manager, src source.SyncingSource) error {
	_ = m.GetClient()       // want `m.GetClient hands out what reads the API server`
	_ = m.GetAPIReader()    // want `m.GetAPIReader hands out what reads the API server`
	_ = m.GetCache()        // want `m.GetCache hands out what reads the API server`
	_ = m.GetFieldIndexer() // want `m.GetFieldIndexer hands out what reads the API server`
	_ = m.GetScheme()
	_ = source.Kind[client.Object](nil, &corev1.Node{}, &handler.EnqueueRequestForObject{}) // want `source.Kind\[client.Object\] watches a kind through the manager's informers`
	return controllerruntime.NewControllerManagedBy(m).
		For(&corev1.Pod{}).                                          // want `For watches a kind through the manager's informers`
		Watches(&corev1.Node{}, &handler.EnqueueRequestForObject{}). // want `Watches watches a kind through the manager's informers`
		WatchesRawSource(src).
		Complete(c)
}
