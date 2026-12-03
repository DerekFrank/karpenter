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

package state

import (
	"container/heap"
	"time"

	"k8s.io/utils/clock"
)

// expiry lapses a store's intent values at their Until, as ttlcache expires its items: each value with an Until is a
// deadline in a min-heap, and one timer, on the store's clock, fires at the heap's head. A lapse zeroes the value with
// a write of its field, which takes a new version of the field, so an Update read before it conflicts, and notifies
// the entry once the store's lock is released. Writing a value replaces its deadline, and an entry dropping drops its
// deadlines. Readers read a value through Intended.At, so a value that lapsed reads as lapsed before the timer fires.
// It's kept under the store's lock.
type expiry[K comparable] struct {
	heap deadlines[K]
	// at is each key's deadlines, by the index of the intent handle whose field lapses.
	at    map[K]map[int]*deadline[K]
	timer clock.Timer
	stop  chan struct{}
	armed time.Time
	// stopped is whether the store closed, after which nothing lapses.
	stopped bool
}

// deadline is when one intent field of one key lapses.
type deadline[K comparable] struct {
	until time.Time
	key   K
	field int
	// index is the deadline's index in the heap.
	index int
}

// deadlines is a min-heap of deadlines, by until.
type deadlines[K comparable] []*deadline[K]

func (d deadlines[K]) Len() int           { return len(d) }
func (d deadlines[K]) Less(i, j int) bool { return d[i].until.Before(d[j].until) }
func (d deadlines[K]) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].index, d[j].index = i, j
}
func (d *deadlines[K]) Push(x any) {
	dl := x.(*deadline[K])
	dl.index = len(*d)
	*d = append(*d, dl)
}
func (d *deadlines[K]) Pop() any {
	old := *d
	dl := old[len(old)-1]
	old[len(old)-1] = nil
	*d = old[:len(old)-1]
	return dl
}

// lapseLocked makes the field of the store's id-th intent handle under key lapse at until, replacing its deadline, or
// never for a zero until, and re-arms the timer at the heap's head.
func (c *core[K, O, D, I]) lapseLocked(key K, id int, until time.Time) {
	e := &c.expiry
	dl, ok := e.at[key][id]
	if !ok && until.IsZero() {
		return
	}
	if ok {
		if until.IsZero() {
			heap.Remove(&e.heap, dl.index)
			delete(e.at[key], id)
			if len(e.at[key]) == 0 {
				delete(e.at, key)
			}
		} else {
			dl.until = until
			heap.Fix(&e.heap, dl.index)
		}
	} else if !until.IsZero() {
		dl := &deadline[K]{until: until, key: key, field: id}
		heap.Push(&e.heap, dl)
		if e.at == nil {
			e.at = map[K]map[int]*deadline[K]{}
		}
		if e.at[key] == nil {
			e.at[key] = map[int]*deadline[K]{}
		}
		e.at[key][id] = dl
	}
	c.armLocked()
}

// dropDeadlinesLocked drops the deadlines of key's intent, for an entry that dropped with it.
func (c *core[K, O, D, I]) dropDeadlinesLocked(key K) {
	e := &c.expiry
	if len(e.at[key]) == 0 {
		return
	}
	for _, dl := range e.at[key] {
		heap.Remove(&e.heap, dl.index)
	}
	delete(e.at, key)
	c.armLocked()
}

// armLocked arms the timer at the heap's head, unless it's armed for it already, and disarms it once nothing can
// lapse.
func (c *core[K, O, D, I]) armLocked() {
	e := &c.expiry
	if e.stopped || len(e.heap) == 0 {
		c.disarmLocked()
		return
	}
	head := e.heap[0].until
	if e.timer != nil && e.armed.Equal(head) {
		return
	}
	c.disarmLocked()
	timer, stop := c.clock.NewTimer(head.Sub(c.clock.Now())), make(chan struct{})
	e.timer, e.stop, e.armed = timer, stop, head
	go func() {
		select {
		case <-timer.C():
			c.expire(timer)
		case <-stop:
		}
	}()
}

func (c *core[K, O, D, I]) disarmLocked() {
	e := &c.expiry
	if e.timer == nil {
		return
	}
	e.timer.Stop()
	close(e.stop)
	e.timer, e.stop, e.armed = nil, nil, time.Time{}
}

// expire lapses every value whose Until has passed, which notifies their entries, and re-arms the timer at the next.
// A timer that was disarmed or replaced after it fired does nothing.
func (c *core[K, O, D, I]) expire(timer clock.Timer) {
	c.mu.Lock()
	defer c.unlock()
	e := &c.expiry
	if e.timer != timer {
		return
	}
	e.timer, e.stop, e.armed = nil, nil, time.Time{}
	now := c.clock.Now()
	for len(e.heap) > 0 && !now.Before(e.heap[0].until) {
		dl := heap.Pop(&e.heap).(*deadline[K])
		if delete(e.at[dl.key], dl.field); len(e.at[dl.key]) == 0 {
			delete(e.at, dl.key)
		}
		f := c.intentFields[dl.field]
		c.intentLocked(dl.key, dl.field, func(i I) I { f.clear(&i); return i })
	}
	c.armLocked()
}

// stopExpiry stops the timer for good, for a store that closed.
func (c *core[K, O, D, I]) stopExpiry() {
	c.mu.Lock()
	defer c.unlock()
	c.expiry.stopped = true
	c.disarmLocked()
}
