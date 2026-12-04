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
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/utils/clock"
)

// expiry lapses a store's intent values at their Until and expires the claims against it at their TTL, as ttlcache
// expires its items: each is a deadline in a min-heap, and one timer, on the store's clock, fires at the heap's head.
// A lapse zeroes the value with a write of its field, which takes a new version of the field, so an Update read before
// it conflicts, and an expiry releases the claim; either notifies the entry once the store's lock is released. Writing
// a value replaces its deadline, an entry dropping drops its deadlines, and a claim that ends or no longer expires
// drops its own. Readers read a value through Intended.At, so a value that lapsed reads as lapsed before the timer
// fires. The heap is kept under the store's lock, and the timer outside it: nothing calls the clock under the lock.
//
// The timer fires through the clock's AfterFunc, so on a fake clock the deadlines a Step passes lapse and expire
// synchronously in the Step, with the time the Step set as now, and a spec that Steps sees them once it returns. A fake
// clock runs an AfterFunc under its own lock, so the clock can't be called while it fires: arming the timer at the
// next deadline after it fires, and any re-arm a write makes while a timer fires anywhere, such as a Derive's commit
// that a lapse notifies, run on a goroutine instead.
type expiry[K comparable] struct {
	heap deadlines
	// at is each key's intent deadlines, by the index of the intent handle whose field lapses.
	at map[K]map[int]*deadline
	// due is the heap's head, when the timer is to fire, or zero once nothing lapses or the store closed.
	due time.Time
	// rearm is whether a write under the lock moved due, so that unlock arms the timer at it after releasing the lock.
	rearm bool
	// stopped is whether the store closed, after which nothing lapses.
	stopped bool

	// timerMu guards timer and timerAt, the timer armed and when it fires. arm takes it, then the store's lock to read
	// due, and calls the clock holding only timerMu.
	timerMu sync.Mutex
	timer   clock.Timer
	timerAt time.Time
}

// deadline is when one intent field of one key lapses, or one claim expires.
type deadline struct {
	until time.Time
	// fire lapses the field or expires the claim, under the store's lock.
	fire func()
	// index is the deadline's index in the heap, or -1 once it left it.
	index int
}

// deadlines is a min-heap of deadlines, by until.
type deadlines []*deadline

func (d deadlines) Len() int           { return len(d) }
func (d deadlines) Less(i, j int) bool { return d[i].until.Before(d[j].until) }
func (d deadlines) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].index, d[j].index = i, j
}
func (d *deadlines) Push(x any) {
	dl := x.(*deadline)
	dl.index = len(*d)
	*d = append(*d, dl)
}
func (d *deadlines) Pop() any {
	old := *d
	dl := old[len(old)-1]
	old[len(old)-1] = nil
	*d = old[:len(old)-1]
	dl.index = -1
	return dl
}

// firing counts the expiry timers firing, across stores. A fake clock fires them under its own lock, and a write a
// firing timer's notification causes can re-arm another store's timer, so while one fires, arm runs on a goroutine.
var firing atomic.Int32

// scheduleLocked adds a deadline that runs fire, under the store's lock, once until passes.
func (c *core[K, O, D, I]) scheduleLocked(until time.Time, fire func()) *deadline {
	dl := &deadline{until: until, fire: fire}
	heap.Push(&c.expiry.heap, dl)
	c.dueLocked()
	return dl
}

// unscheduleLocked drops a deadline, if it's still in the heap.
func (c *core[K, O, D, I]) unscheduleLocked(dl *deadline) {
	if dl == nil || dl.index < 0 {
		return
	}
	heap.Remove(&c.expiry.heap, dl.index)
	c.dueLocked()
}

// dueLocked moves due to the heap's head, and has unlock re-arm the timer if it moved.
func (c *core[K, O, D, I]) dueLocked() {
	e := &c.expiry
	var due time.Time
	if !e.stopped && len(e.heap) > 0 {
		due = e.heap[0].until
	}
	if !due.Equal(e.due) {
		e.due, e.rearm = due, true
	}
}

// lapseLocked makes the field of the store's id-th intent handle under key lapse at until, replacing its deadline, or
// never for a zero until.
func (c *core[K, O, D, I]) lapseLocked(key K, id int, until time.Time) {
	e := &c.expiry
	dl, ok := e.at[key][id]
	switch {
	case ok && until.IsZero():
		c.unscheduleLocked(dl)
		if delete(e.at[key], id); len(e.at[key]) == 0 {
			delete(e.at, key)
		}
	case ok:
		dl.until = until
		heap.Fix(&e.heap, dl.index)
		c.dueLocked()
	case !until.IsZero():
		if e.at == nil {
			e.at = map[K]map[int]*deadline{}
		}
		if e.at[key] == nil {
			e.at[key] = map[int]*deadline{}
		}
		e.at[key][id] = c.scheduleLocked(until, func() {
			if delete(e.at[key], id); len(e.at[key]) == 0 {
				delete(e.at, key)
			}
			f := c.intentFields[id]
			c.intentLocked(key, id, func(i I) I { f.clear(&i); return i })
		})
	}
}

// dropDeadlinesLocked drops the deadlines of key's intent, for an entry that dropped with it.
func (c *core[K, O, D, I]) dropDeadlinesLocked(key K) {
	e := &c.expiry
	for _, dl := range e.at[key] {
		c.unscheduleLocked(dl)
	}
	delete(e.at, key)
}

// arm arms the timer at due, or stops it once nothing lapses, unless it's armed at due already. It runs without the
// store's lock, on a goroutine while a timer fires (see firing).
func (c *core[K, O, D, I]) arm() {
	if firing.Load() > 0 {
		go c.armNow()
		return
	}
	c.armNow()
}

func (c *core[K, O, D, I]) armNow() {
	e := &c.expiry
	e.timerMu.Lock()
	c.mu.Lock()
	due := e.due
	c.mu.Unlock()
	if e.timer != nil && e.timerAt.Equal(due) {
		e.timerMu.Unlock()
		return
	}
	if e.timer != nil {
		e.timer.Stop()
		e.timer, e.timerAt = nil, time.Time{}
	}
	if due.IsZero() {
		e.timerMu.Unlock()
		return
	}
	wait := due.Sub(c.clock.Now())
	if wait <= 0 {
		// Due already, such as the next deadline once the timer that fired before it re-armed late: a fake clock fires
		// a timer only on a Step, so it expires now.
		e.timerMu.Unlock()
		c.fire(due, nil)
		return
	}
	fired := &atomic.Pointer[clock.Timer]{}
	timer := c.clock.AfterFunc(wait, func() { c.fire(due, fired.Load()) })
	fired.Store(&timer)
	e.timer, e.timerAt = timer, due
	e.timerMu.Unlock()
}

// fire lapses every value and expires every claim whose deadline has passed at at, the deadline the timer was armed
// for, or the time a fake clock's Step set, which the timer's channel holds, if it's later; which notifies their
// entries, and re-arms the timer at the next deadline. A timer whose deadline is no longer due, as a write moved it,
// does nothing.
func (c *core[K, O, D, I]) fire(at time.Time, timer *clock.Timer) {
	firing.Add(1)
	defer firing.Add(-1)
	now := at
	if timer != nil {
		select {
		case t := <-(*timer).C():
			if t.After(now) {
				now = t
			}
		default:
		}
	}
	c.mu.Lock()
	e := &c.expiry
	if e.stopped || !e.due.Equal(at) {
		c.unlock()
		return
	}
	for len(e.heap) > 0 && !now.Before(e.heap[0].until) {
		heap.Pop(&e.heap).(*deadline).fire()
	}
	c.dueLocked()
	c.unlock()
}

// stopExpiry stops the timer for good, for a store that closed.
func (c *core[K, O, D, I]) stopExpiry() {
	c.mu.Lock()
	c.expiry.stopped = true
	c.dueLocked()
	c.unlock()
}
