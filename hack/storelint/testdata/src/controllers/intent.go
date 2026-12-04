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

package controllers

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/state"
)

// windowWriter holds the Windows handle, so it writes Window, through the handle's Update, and not Backoff.
type windowWriter struct {
	windows *cluster.Windows
}

// direct writes the window straight on the entry.
func (w *windowWriter) direct() {
	e, _ := w.windows.Get("a")
	e.Intent.Window.Value = 1
	_ = w.windows.Update("a", &e)
	e.Intent.Window.Value = 2 // want `e.Intent.Window.Value writes the intent cluster.PoolIntent.Window with no Update of its handle after it`
}

// local writes the window through a local holding its address, or the Intent's.
func (w *windowWriter) local() {
	e, _ := w.windows.Get("a")
	window := &e.Intent.Window
	window.Value = 1
	_ = w.windows.Update("a", &e)
	in := &e.Intent
	in.Window.Value = 2             // want `in.Window.Value writes the intent cluster.PoolIntent.Window with no Update`
	*window = state.Intended[int]{} // want `\*window writes the intent cluster.PoolIntent.Window with no Update`
}

// pointer writes the window through a pointer to the entry.
func (w *windowWriter) pointer() {
	e, _ := w.windows.Get("a")
	p := &e
	p.Intent.Window = state.Intended[int]{Value: 1}
	_ = w.windows.Update("a", p)
	p.Intent.Window.Value++ // want `p.Intent.Window.Value writes the intent cluster.PoolIntent.Window with no Update`
}

// setWindow writes the window of the entry it's passed, for its caller to Update.
func setWindow(e *cluster.PoolEntry, v int) { e.Intent.Window.Value = v }

// helper writes the window through a helper.
func (w *windowWriter) helper() {
	e, _ := w.windows.Get("a")
	setWindow(&e, 1)
	_ = w.windows.Update("a", &e)
	setWindow(&e, 2) // want `setWindow\(&e, 2\) writes the intent cluster.PoolIntent.Window with no Update`
}

// closure writes and Updates the window in the closure it retries.
func (w *windowWriter) closure() {
	_ = func() error {
		e, _ := w.windows.Get("a")
		e.Intent.Window.Value = 1
		return w.windows.Update("a", &e)
	}()
	_ = func() error {
		e, _ := w.windows.Get("a")
		e.Intent.Window.Value = 1 // want `e.Intent.Window.Value writes the intent cluster.PoolIntent.Window with no Update`
		return nil
	}()
}

// unheld writes the back-off, whose handle the package doesn't hold.
func (w *windowWriter) unheld() {
	e, _ := w.windows.Get("a")
	e.Intent.Backoff.Value = 1 // want `e.Intent.Backoff.Value writes the intent cluster.PoolIntent.Backoff in a package that holds no handle of it`
	_ = w.windows.Update("a", &e)
}

// derive writes entries' Derived, which only Derives and Earmark write.
func derive(e cluster.PoolEntry, p *cluster.PoolEntry, n cluster.NodeClaimEntry) {
	e.Derived = 1               // want `e.Derived writes an entry's Derived: only Derives and Earmark write Derived`
	p.Derived++                 // want `p.Derived writes an entry's Derived`
	n.Derived.Linked.Node = nil // want `n.Derived.Linked.Node writes an entry's Derived`
	d := &n.Derived
	d.Linked = cluster.LinkedNode{} // want `d.Linked writes an entry's Derived`
	copied := n.Derived
	copied.Linked = cluster.LinkedNode{}
	_ = copied
}

// rebuild builds a second handle of Window on the store type pkg/cluster built it on.
func rebuild() {
	store := state.NewStore[string, string, int, cluster.PoolIntent]()                                // want `state.NewStore builds a store`
	_ = state.NewIntent(store, func(i *cluster.PoolIntent) *state.Intended[int] { return &i.Window }) // want `state.NewIntent builds a store` `a second handle of cluster.PoolIntent.Window on state.Store\[string, string, int, cluster.PoolIntent\]: each intent field has one handle, built once \(first at cluster/intent.go:48\)`
}
