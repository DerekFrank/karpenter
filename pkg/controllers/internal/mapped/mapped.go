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

// Package mapped holds a source that wakes a controller on another kind's store: it maps each request a store's Source
// enqueues to requests for the controller's own key, such as a NodeClass's to its NodePools'.
package mapped

import (
	"context"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Source starts src, a store's Source, on a queue that enqueues the requests to returns for each request src enqueues,
// and is synced once src is. to reads the stores as they are when src enqueues, so a request for a key that's gone maps
// only to what to finds without its entry.
func Source(src source.SyncingSource, to func(reconcile.Request) []reconcile.Request) source.SyncingSource {
	return mapped{SyncingSource: src, to: to}
}

type mapped struct {
	source.SyncingSource
	to func(reconcile.Request) []reconcile.Request
}

func (m mapped) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return m.SyncingSource.Start(ctx, mappedQueue{TypedRateLimitingInterface: queue, to: m.to})
}

// mappedQueue is the controller's queue src enqueues on: a request is the requests to maps it to.
type mappedQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	to func(reconcile.Request) []reconcile.Request
}

func (q mappedQueue) Add(r reconcile.Request) {
	for _, req := range q.to(r) {
		q.TypedRateLimitingInterface.Add(req)
	}
}
