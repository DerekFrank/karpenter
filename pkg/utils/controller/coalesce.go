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

package controller

import (
	"context"
	"sync"
	"time"

	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Coalesce returns src with its wakes enqueued at most once a period, timed by clk: the first wake after a quiet period
// is enqueued at once, and the wakes within a period of it are enqueued once, as the period ends, so that the pass it
// runs sees every one of them. The wake due at a period's end is clk's timer, not the queue's AddAfter: the queue keeps
// only the earliest of an item's delayed adds, so a wake due at the next period's end, added as the last one comes due
// but before the queue hands it out, would be dropped, and with it the pass for the changes after the last.
func Coalesce(src source.SyncingSource, period time.Duration, clk clock.WithDelayedExecution) source.SyncingSource {
	return coalesced{SyncingSource: src, period: period, clock: clk}
}

type coalesced struct {
	source.SyncingSource
	period time.Duration
	clock  clock.WithDelayedExecution
}

func (c coalesced) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return c.SyncingSource.Start(ctx, &coalescingQueue{TypedRateLimitingInterface: queue, period: c.period, clock: c.clock})
}

// coalescingQueue is a queue whose Add enqueues at most once a period.
type coalescingQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	period time.Duration
	clock  clock.WithDelayedExecution

	mu sync.Mutex
	// next is when the last Add was, or is due to be, enqueued.
	next time.Time
}

func (q *coalescingQueue) Add(item reconcile.Request) {
	q.mu.Lock()
	now := q.clock.Now()
	switch {
	case now.Before(q.next):
		// An Add is due after this one, and the pass it runs sees this change.
		q.mu.Unlock()
		return
	case now.Before(q.next.Add(q.period)):
		q.next = q.next.Add(q.period)
		due := q.next.Sub(now)
		q.mu.Unlock()
		q.clock.AfterFunc(due, func() { q.TypedRateLimitingInterface.Add(item) })
		return
	default:
		q.next = now
		q.mu.Unlock()
		q.TypedRateLimitingInterface.Add(item)
	}
}
