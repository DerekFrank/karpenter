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
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/state/overlay"
)

// StoreOption configures a store: WithClock, WithEqual for a store from NewStore, and WithFilter for an object store.
type StoreOption interface{ storeOption() }

type clockOption struct{ clock clock.WithDelayedExecution }

func (clockOption) storeOption() {}

// WithClock makes the store's holds expire on clk, rather than on the real clock, such as the operator's clock, which a
// suite steps. clk has AfterFunc, as the real and fake clocks do, or WithClock panics.
func WithClock(clk clock.Clock) StoreOption {
	delayed, ok := clk.(clock.WithDelayedExecution)
	if !ok {
		panic(fmt.Sprintf("WithClock of a %T, which has no AfterFunc", clk))
	}
	return clockOption{clock: delayed}
}

type equalOption[O any] struct{ equal func(a, b O) bool }

func (equalOption[O]) storeOption() {}

// WithEqual makes a store from NewStore compare an object Feed reports with the one it holds by equal, rather than by
// reflect.DeepEqual, for an O whose values reflection mustn't walk: one holding scheduling.Requirements, whose String
// caches itself lazily, which a DeepEqual reads while another goroutine's String writes it, and which makes two equal
// Requirements compare unequal by whether either has been printed.
func WithEqual[O any](equal func(a, b O) bool) StoreOption { return equalOption[O]{equal: equal} }

type filterOption[S client.Object] struct{ in func(S) bool }

func (filterOption[S]) storeOption() {}

// WithFilter holds only the objects in accepts: those for which in returns true. A store holds every object of its
// kind, and a Derivation's zero key does the filtering; a filter is for a kind whose objects cost memory to hold,
// measured first.
func WithFilter[S client.Object](in func(S) bool) StoreOption { return filterOption[S]{in: in} }

// keyOf returns the func that keys an object of a store keyed by K by its namespaced name: a string K keys a
// cluster-scoped object by its name, and a types.NamespacedName K by the namespaced name itself. The key is a function
// of the name, since a removal has no object to key. Any other K panics.
func keyOf[K comparable]() func(types.NamespacedName) K {
	if key, ok := any(func(name types.NamespacedName) string { return name.Name }).(func(types.NamespacedName) K); ok {
		return key
	}
	if key, ok := any(func(name types.NamespacedName) types.NamespacedName { return name }).(func(types.NamespacedName) K); ok {
		return key
	}
	panic(fmt.Sprintf("an object store keyed by %T: key one by string or types.NamespacedName", *new(K)))
}

// NewObjectStore returns the store of the objects of kind S that from, the overlay client's Source of the kind, holds,
// keyed by K: by name for a string K, and by namespaced name for a types.NamespacedName K; any other K panics. It's
// level-triggered: on each key from notifies, it reads that object's newest version from from and holds it, or drops
// the entry once from no longer holds it, so a version from skips, repeats or delivers late never reaches it. A new UID
// under a name replaces the object, which ends the holds on its entry. It's synced once from is and it has applied every
// key from held then; Start waits for that, as a manager runnable. A nil from is a kind the client doesn't overlay, such
// as one whose CRD only a feature gate installs: the store holds nothing, and is synced.
func NewObjectStore[K comparable, S client.Object, D any](from *overlay.Source, opts ...StoreOption) *Store[K, S, D] {
	key := keyOf[K]()
	in := func(S) bool { return true }
	var clk clock.WithDelayedExecution = clock.RealClock{}
	for _, opt := range opts {
		switch o := opt.(type) {
		case filterOption[S]:
			in = o.in
		case clockOption:
			clk = o.clock
		default:
			panic(fmt.Sprintf("%T doesn't configure a store of %T keyed by %T", opt, *new(S), *new(K)))
		}
	}
	c := newCore[K, S, D](clk)
	n := &objects[K, S, D]{core: c, from: from, key: key, in: in, unsubscribe: func() {}}
	c.objects = n
	if from == nil {
		n.swept.Store(true)
		return &Store[K, S, D]{Reader[K, S, D]{c}}
	}
	n.unsubscribe = from.Subscribe(n.apply)
	if from.HasSynced() {
		n.sweep()
	}
	return &Store[K, S, D]{Reader[K, S, D]{c}}
}

// Start waits for an object store's source to sync, then applies every object it holds, until ctx is done. It
// implements manager.Runnable. A store from NewStore has no source, so Start of one panics.
func (s *Store[K, O, D]) Start(ctx context.Context) error {
	if s.s.objects == nil {
		panic("Start of a store from NewStore")
	}
	return s.s.objects.start(ctx)
}

// feed keeps an object store current: it follows the store's source.
type feed interface {
	// start waits for the source to sync, then applies every key it holds, until ctx is done.
	start(ctx context.Context) error
	// synced returns whether the source has synced and the store has applied every key it held then.
	synced() bool
	// stop stops following the source.
	stop()
}

// objects follows the overlay's Source of one kind into an object store.
type objects[K comparable, S client.Object, D any] struct {
	core *core[K, S, D]
	// from is the Source the store follows, or nil for a kind the client doesn't overlay.
	from  *overlay.Source
	key   func(types.NamespacedName) K
	in    func(S) bool
	swept atomic.Bool
	// unsubscribe stops following from.
	unsubscribe func()
}

func (n *objects[K, S, D]) synced() bool {
	return n.swept.Load() && (n.from == nil || n.from.HasSynced())
}

// start waits for from to sync, then applies every key it holds. Notifications meanwhile apply the newest version too,
// which is idempotent.
func (n *objects[K, S, D]) start(ctx context.Context) error {
	if !n.swept.Load() && toolscache.WaitForCacheSync(ctx.Done(), n.from.HasSynced) {
		n.sweep()
	}
	<-ctx.Done()
	return nil
}

func (n *objects[K, S, D]) stop() { n.unsubscribe() }

// sweep applies every key from holds, then delivers each one's entry to the store's subscribers on its own goroutine
// before it reports the store swept. A notification can commit a key on another goroutine before the sweep reads it, and
// notifies that goroutine's subscribers only after its unlock, so the sweep's own apply of the key, which then commits
// nothing, would otherwise let the store report synced before the Derivations from it have run for an object the source
// held when it synced. Subscribers are level-based, so the extra delivery is a recompute that compares equal.
func (n *objects[K, S, D]) sweep() {
	for _, name := range n.from.Keys() {
		n.apply(name)
		n.core.touch(n.key(name))
	}
	n.swept.Store(true)
}

// apply holds the newest version of the object named name. It reads it without the store's lock, and commits it only if
// it's newer than the entry's, so an older read loses to a newer one. A removal has no version, so a read from before a
// removal can commit after it once from has dropped the object's UID; apply reads again after each commit, and repeats
// while what it reads isn't what it committed, so the last commit is from a read after every earlier one.
func (n *objects[K, S, D]) apply(name types.NamespacedName) {
	k := n.key(name)
	obj, ok := n.read(name)
	for {
		n.commit(name, k, obj, ok)
		again, held := n.read(name)
		if held == ok && (!ok || any(again) == any(obj)) {
			return
		}
		obj, ok = again, held
	}
}

// read returns the newest version of the object named name that the store holds, if from holds one it accepts.
func (n *objects[K, S, D]) read(name types.NamespacedName) (S, bool) {
	var obj S
	o, ok := n.from.Get(name)
	if ok {
		obj, ok = o.(S)
		ok = ok && n.in(obj)
	}
	return obj, ok
}

// commit holds obj under k, or removes k's object when ok is false. Within one object, an older resourceVersion loses,
// and one as new as the object held replaces it, so the store converges on the copy the source serves last for a version,
// such as the cache's copy of an overlay write. A removed object, and one another UID replaced, joins the slot's gone set while from still
// holds its UID, so a stale read of it loses, and the next object under the name is a new object, which ends the
// holds on the entry.
func (n *objects[K, S, D]) commit(name types.NamespacedName, k K, obj S, ok bool) {
	c := n.core
	c.mu.Lock()
	defer c.unlock()
	cur, _ := c.load(k)
	switch {
	case ok && slices.Contains(cur.gone, obj.GetUID()):
	case ok && cur.exists && cur.entry.Object.GetUID() == obj.GetUID():
		if any(cur.entry.Object) != any(obj) && resourceVersion(obj) >= resourceVersion(cur.entry.Object) {
			c.objectLocked(k, obj, true)
		}
	case ok && cur.exists && resourceVersion(obj) < resourceVersion(cur.entry.Object):
		// resourceVersions order every object of a kind, so an older UID's object is older than the one that replaced it.
	case ok:
		if cur.exists {
			n.buryLocked(name, k, cur)
		}
		c.objectLocked(k, obj, true)
	case cur.exists && !n.serves(name, cur.entry.Object):
		// A read that found the object gone can commit after a newer read found it back under another UID, so the
		// removal commits only while from still doesn't serve the object the store holds.
		n.buryLocked(name, k, cur)
	}
	n.pruneLocked(name, k)
}

// serves returns whether from serves obj, by its UID, under name now, as an object the store accepts.
func (n *objects[K, S, D]) serves(name types.NamespacedName, obj S) bool {
	o, ok := n.read(name)
	return ok && o.GetUID() == obj.GetUID()
}

// buryLocked removes k's object, and records its UID as gone while from still holds it, so that a stale read of it is
// dropped. Once from doesn't hold the UID no event of it can arrive, which is what pruneLocked drops a record on, so
// recording one then would only be undone.
func (n *objects[K, S, D]) buryLocked(name types.NamespacedName, k K, cur *slot[S, D]) {
	next := *cur
	next.exists = false
	var none S
	next.entry.Object = none
	if uid := cur.entry.Object.GetUID(); n.from.Holds(name, uid) {
		next.gone = append(slices.Clip(cur.gone), uid)
	}
	n.core.storeLocked(k, cur, &next)
	n.core.goneLocked(k)
}

// pruneLocked drops the UIDs gone under k that from no longer holds: from has dropped them, so no read can return them
// again.
func (n *objects[K, S, D]) pruneLocked(name types.NamespacedName, k K) {
	cur, ok := n.core.load(k)
	if !ok || len(cur.gone) == 0 {
		return
	}
	gone := slices.DeleteFunc(slices.Clone(cur.gone), func(uid types.UID) bool { return !n.from.Holds(name, uid) })
	if len(gone) == len(cur.gone) {
		return
	}
	next := *cur
	next.gone = gone
	if !next.exists && len(gone) == 0 && n.core.refs[k] == 0 {
		n.core.slots.Delete(k)
		return
	}
	n.core.slots.Store(k, &next)
}

func resourceVersion(obj client.Object) uint64 {
	rv, _ := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
	return rv
}
