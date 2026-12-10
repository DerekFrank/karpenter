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

// Package vpa publishes the events the VPA prediction feed, a cluster state hydrator, decides on.
package vpa

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/events"
)

// Controller publishes the events the VPA prediction feed records on the prediction store (prediction.SourceEvent),
// each once per source version: the feed, in pkg/cluster, writes nothing to the API server. It reconciles each source
// as its recorded event changes (prediction.Store.EventSource).
type Controller struct {
	store    *prediction.Store
	recorder events.Recorder
	mu       sync.Mutex
	// published is, by source, the version whose event the controller last published.
	published map[types.NamespacedName]string
}

func NewController(store *prediction.Store, recorder events.Recorder) *Controller {
	return &Controller{store: store, recorder: recorder, published: map[types.NamespacedName]string{}}
}

func (c *Controller) Name() string {
	return "vpa.events"
}

// Reconcile publishes the source's recorded event unless it has published its version, and forgets a source whose
// event is gone.
func (c *Controller) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.store.Event(req.NamespacedName)
	if !ok {
		delete(c.published, req.NamespacedName)
		return reconcile.Result{}, nil
	}
	if c.published[e.Source] == e.Version {
		return reconcile.Result{}, nil
	}
	c.recorder.Publish(e.Event)
	c.published[e.Source] = e.Version
	return reconcile.Result{}, nil
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(c.store.EventSource()).
		Complete(c)
}
