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

package statetest

import (
	"context"
	"fmt"
	"sync"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Notified follows src, a store's Source or a state.Wake, as a controller does, and calls fn with each request it
// enqueues from then on: a store's Source enqueues the key of each change of an entry it follows, and a Wake an empty
// request for each change of any of its stores. fn runs on the goroutine that made the change, once the store's lock
// is released, so it reads the store as the change left it or later, and must be cheap and never block. The requests
// src enqueues as it starts, one per entry the stores hold, aren't passed to fn. Notified returns the func that stops
// it, after which fn is never called. It panics if src can't start, as a Source of a store whose keys name no request
// does: follow that one under a state.Wake.
func Notified(src source.SyncingSource, fn func(reconcile.Request)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	n := &notified{fn: fn}
	if err := src.Start(ctx, queue{add: n.add}); err != nil {
		cancel()
		panic(fmt.Sprintf("starting %T, %s", src, err))
	}
	n.mu.Lock()
	n.started = true
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.stopped = true
		n.mu.Unlock()
		cancel()
	}
}

type notified struct {
	fn func(reconcile.Request)
	// mu guards started and stopped; a call of fn holds it for reading, so that once stop returns no call of fn runs.
	mu               sync.RWMutex
	started, stopped bool
}

func (n *notified) add(r reconcile.Request) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.started && !n.stopped {
		n.fn(r)
	}
}

// queue is a workqueue whose Add calls add, the only method a store's Source calls.
type queue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	add func(reconcile.Request)
}

func (q queue) Add(r reconcile.Request) { q.add(r) }
