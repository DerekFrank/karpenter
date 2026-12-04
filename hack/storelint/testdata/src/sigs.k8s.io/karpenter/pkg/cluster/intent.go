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

package cluster

import "sigs.k8s.io/karpenter/pkg/state"

// PoolIntent is the intent on a pool's entry: Window has the Windows handle, Backoff the package's own, and Unheld none.
type PoolIntent struct {
	Window  state.Intended[int]
	Backoff state.Intended[int]
	Unheld  state.Intended[int]
}

type PoolEntry = state.Entry[string, int, PoolIntent]

type poolStore = state.Store[string, string, int, PoolIntent]

// newHandle builds the handle of the field it's passed, as pkg/cluster/internal/intent's New does.
func newHandle[V any](store *poolStore, field func(*PoolIntent) *state.Intended[V]) *state.Intent[string, string, int, PoolIntent, V] { // want newHandle:"builds" newHandle:"intentConstructor"
	return state.NewIntent(store, field)
}

// Windows holds the handle of Window, for a writer outside the package.
type Windows struct { // want Windows:"handles"
	state.Reader[string, string, int, PoolIntent]
	intent *state.Intent[string, string, int, PoolIntent, int]
}

func (w *Windows) Update(name string, e *PoolEntry) error { return w.intent.Update(name, e) }

func windowOf(i *PoolIntent) *state.Intended[int] { return &i.Window }

func NewWindows(store *poolStore) *Windows { // want NewWindows:"builds"
	return &Windows{Reader: store.Reader, intent: newHandle(store, windowOf)}
}

// backoffs holds the handle of Backoff, which the package writes itself.
type backoffs struct { // want backoffs:"handles"
	store  *poolStore
	intent *state.Intent[string, string, int, PoolIntent, int]
}

func newBackoffs(store *poolStore) *backoffs { // want newBackoffs:"builds"
	return &backoffs{store: store, intent: state.NewIntent(store, func(i *PoolIntent) *state.Intended[int] { return &i.Backoff })}
}

// again builds a second handle of Window on the pool store, twice.
func again(store *poolStore) { // want again:"builds"
	_ = newHandle(store, func(i *PoolIntent) *state.Intended[int] { return &i.Window }) // want `a second handle of cluster.PoolIntent.Window on state.Store\[string, string, int, cluster.PoolIntent\]: each intent field has one handle, built once \(first at cluster/intent.go:48\)`
	_ = state.NewIntent(store, windowOf)                                                // want `a second handle of cluster.PoolIntent.Window`
	// A store of another type has its own handle of Window.
	_ = state.NewIntent(state.NewStore[int, string, int, PoolIntent](), windowOf)
}

// record writes Backoff and Updates it through its handle.
func (b *backoffs) record(name string) error {
	e, _ := b.store.Get(name)
	e.Intent.Backoff.Value++
	return b.intent.Update(name, &e)
}

// late writes Backoff after its Update, and Unheld, which has no handle.
func (b *backoffs) late(name string) {
	e, _ := b.store.Get(name)
	_ = b.intent.Update(name, &e)
	e.Intent.Backoff.Value = 1 // want `e.Intent.Backoff.Value writes the intent cluster.PoolIntent.Backoff with no Update of its handle after it`
	e.Intent.Unheld.Value = 1  // want `e.Intent.Unheld.Value writes the intent cluster.PoolIntent.Unheld in a package that holds no handle of it`
}

// Ref names a pool.
type Ref struct{ Kind, Name string }

// Classes reads pools by their Ref.
type Classes struct{ store *poolStore }

// Get reads the pool ref names, by its name.
func (c *Classes) Get(ref Ref) (PoolEntry, bool) { return c.store.Get(ref.Name) } // want Get:"getsKey"

// Publisher writes the window of an entry its caller read before it asked something slow.
type Publisher struct{ windows *Windows }

// Publish writes the window to e, the entry of the pool ref names its caller read.
func (p *Publisher) Publish(ref Ref, e *PoolEntry) error { // want Publish:"updatesEntry"
	e.Intent.Window.Value = 1
	return p.windows.Update(ref.Name, e)
}
