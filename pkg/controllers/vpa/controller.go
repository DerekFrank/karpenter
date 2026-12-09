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
	"time"

	"github.com/awslabs/operatorpkg/reconciler"
	"github.com/awslabs/operatorpkg/singleton"
	"k8s.io/apimachinery/pkg/types"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/events"
)

// period is how often the controller publishes the events recorded since its last pass: the feed records them on the
// prediction store, which has no source to wake on.
const period = 10 * time.Second

// Controller publishes the events the VPA prediction feed records on the prediction store (prediction.SourceEvent),
// each once per source version: the feed, in pkg/cluster, writes nothing to the API server.
type Controller struct {
	store    *prediction.Store
	recorder events.Recorder
	// published is, by source, the version whose event the controller last published.
	published map[types.NamespacedName]string
}

func NewController(store *prediction.Store, recorder events.Recorder) *Controller {
	return &Controller{store: store, recorder: recorder, published: map[types.NamespacedName]string{}}
}

func (c *Controller) Name() string {
	return "vpa.events"
}

// Reconcile publishes each recorded event whose version it hasn't published, and forgets the sources whose events are
// gone.
func (c *Controller) Reconcile(_ context.Context) (reconciler.Result, error) {
	recorded := map[types.NamespacedName]bool{}
	for _, e := range c.store.Events() {
		recorded[e.Source] = true
		if c.published[e.Source] == e.Version {
			continue
		}
		c.recorder.Publish(e.Event)
		c.published[e.Source] = e.Version
	}
	for source := range c.published {
		if !recorded[source] {
			delete(c.published, source)
		}
	}
	return reconciler.Result{RequeueAfter: period}, nil //statelint:poll the prediction store's events, which no source wakes on
}

func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	return controllerruntime.NewControllerManagedBy(m).
		Named(c.Name()).
		WatchesRawSource(singleton.Source()).
		Complete(singleton.AsReconciler(c))
}
