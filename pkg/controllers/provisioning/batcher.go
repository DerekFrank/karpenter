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

package provisioning

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// Batcher separates a stream of Trigger() calls into windowed slices. The
// window is dynamic and will be extended if additional items are added up to a
// maximum batch duration. Each trigger also wakes the controller its Source is
// registered on.
type Batcher[T comparable] struct {
	trigger chan struct{}
	// wake carries a trigger to Source, which enqueues the singleton's one request.
	wake chan event.GenericEvent
	clk  clock.Clock

	mu    sync.RWMutex
	elems sets.Set[T]
	// drained are the elements the last Drain's run covers, which runs in place of a batching window. Their triggers
	// are absorbed into it, rather than start another, while that window would have gone on: while the run runs, then
	// for as long as they arrive within idle of the run's end or of the last absorbed, up to max from the Drain.
	drained     sets.Set[T]
	drainedAt   time.Time
	drainedLast time.Time
	idle, max   time.Duration
}

// NewBatcher is a constructor for the Batcher
func NewBatcher[T comparable](clk clock.Clock) *Batcher[T] {
	return &Batcher[T]{
		trigger: make(chan struct{}, 1),
		wake:    make(chan event.GenericEvent, 1),
		clk:     clk,
		elems:   sets.New[T](),
	}
}

// Trigger causes the batcher to start a batching window, or extend the current batching window if it hasn't reached the
// maximum length.
func (b *Batcher[T]) Trigger(elem T) {
	// Don't trigger if we've already triggered for this element
	b.mu.RLock()
	seen, draining := b.elems.Has(elem), b.drained != nil
	b.mu.RUnlock()
	if seen || (draining && b.absorb(elem)) {
		return
	}
	b.arm()
	b.mu.Lock()
	b.elems.Insert(elem)
	b.mu.Unlock()
}

// TriggerNow should be used when there is no reliable dedupe key. Callers with stable trigger keys should
// prefer Trigger in order to utilize batching semantics to reduce repeated work.
func (b *Batcher[T]) TriggerNow() {
	b.arm()
}

// arm idempotently arms the trigger, then wakes the Source. Neither send blocks: a trigger or a wake already pending
// covers this one, since the run it wakes consumes the trigger.
func (b *Batcher[T]) arm() {
	select {
	case b.trigger <- struct{}{}:
	default:
	}
	select {
	case b.wake <- event.GenericEvent{}:
	default:
	}
}

// Source enqueues the singleton's one request on each trigger, so the controller runs only once there's a trigger to
// batch. It drops the wake while quiet returns true: the trigger stays armed for the run that ends the quiet to Drain.
func (b *Batcher[T]) Source(quiet func() bool) source.Source {
	return source.Channel(b.wake, handler.Funcs{
		GenericFunc: func(_ context.Context, _ event.GenericEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if quiet() {
				return
			}
			queue.Add(reconcile.Request{})
		},
	})
}

// absorb returns whether elem's trigger is absorbed into the last Drain's run, which covers it, ending the absorbing
// once the window that run stands in for would have ended.
func (b *Batcher[T]) absorb(elem T) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.drained == nil {
		return false
	}
	now := b.clk.Now()
	if now.Sub(b.drainedAt) >= b.max || (!b.drainedLast.IsZero() && now.Sub(b.drainedLast) >= b.idle) {
		b.drained = nil
		return false
	}
	if !b.drained.Has(elem) {
		return false
	}
	if !b.drainedLast.IsZero() {
		b.drainedLast = now
	}
	return true
}

// Drain consumes a pending trigger and resets the tracked elements without batching, for a run that covers every
// trigger armed so far, and the covered elements, without waiting on them. The run stands in for a batching window:
// until done, which the run calls once it ends, and then for as long as the window would have gone on, a trigger
// for an element it covers is absorbed rather than start another window.
func (b *Batcher[T]) Drain(ctx context.Context, covered ...T) (done func()) {
	select {
	case <-b.trigger:
	default:
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.drained = b.elems.Insert(covered...)
	b.elems = sets.New[T]()
	at := b.clk.Now()
	b.drainedAt, b.drainedLast = at, time.Time{}
	b.idle, b.max = options.FromContext(ctx).BatchIdleDuration, options.FromContext(ctx).BatchMaxDuration
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		// A later Drain's run has its own end.
		if b.drained != nil && b.drainedAt.Equal(at) {
			b.drainedLast = b.clk.Now()
		}
	}
}

// Wait starts a batching window if a trigger is pending, and continues waiting as long as it continues receiving
// triggers within the idleDuration, up to the maxDuration. It returns false at once if no trigger is pending: the next
// trigger wakes the controller through Source.
func (b *Batcher[T]) Wait(ctx context.Context) bool {
	// Ensure that we always reset our tracked elements at the end of a Wait() statement
	defer func() {
		b.mu.Lock()
		b.elems.Clear()
		b.mu.Unlock()
	}()

	select {
	case <-b.trigger:
		// start the batching window after the first item is received
	default:
		return false
	}
	timeout := b.clk.NewTimer(options.FromContext(ctx).BatchMaxDuration)
	idle := b.clk.NewTimer(options.FromContext(ctx).BatchIdleDuration)
	defer func() {
		timeout.Stop()
		idle.Stop()
	}()

	for {
		select {
		case <-b.trigger:
			// correct way to reset an active timer per docs
			if !idle.Stop() {
				<-idle.C()
			}
			idle.Reset(options.FromContext(ctx).BatchIdleDuration)
		case <-timeout.C():
			return true
		case <-idle.C():
			return true
		}
	}
}
