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

import (
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
)

// DriftBackoff is a NodePool's drift replacement back-off: how far it has escalated, and the last failure that armed or
// escalated it. It's held on the NodePool's entry with no TTL: disruption releases it once a drift replacement succeeds
// or the NodePool has no drifted NodeClaims left, and it ends with the NodePool, or once another UID replaces it. Its
// window is DriftWindow.
type DriftBackoff struct {
	// Level is how many failures armed or escalated the back-off since it was last reset, up to the level whose window
	// saturates.
	Level int
	// LastFailure is when the last failure that armed or escalated the back-off was recorded.
	LastFailure time.Time
}

// Equal compares the level and the instant of the last failure: a time.Time's == also compares its monotonic reading
// and location, which a copy of the same instant needn't share.
func (b DriftBackoff) Equal(o DriftBackoff) bool {
	return b.Level == o.Level && b.LastFailure.Equal(o.LastFailure)
}

// DriftWindow is a NodePool's drift back-off window: the back-off level that armed it, and its end. It's held on the
// NodePool's entry until its end, at which the store expires it.
type DriftWindow struct {
	Level int
	Until time.Time
}

// Equal compares the level and the instant the window ends, as DriftBackoff.Equal does.
func (w DriftWindow) Equal(o DriftWindow) bool {
	return w.Level == o.Level && w.Until.Equal(o.Until)
}

// DriftBackoffOf returns the NodePool's drift back-off, held until it's reset: its level is 0 for a healthy NodePool.
func DriftBackoffOf(e NodePoolEntry) DriftBackoff { return e.Derived.DriftBackoff }

// DriftWindowOf returns the NodePool's drift back-off window as it's held, the zero window once it ended. A decision
// reads it at an instant with DriftBackoffAt.
func DriftWindowOf(e NodePoolEntry) DriftWindow { return e.Derived.DriftWindow }

// DriftBackoffAt returns the NodePool's drift back-off window at now: its level, its end, and whether it holds then. A
// window holds until its Until, at which the store expires it, and reads as ended from then on, however late the store
// expires it.
func DriftBackoffAt(e NodePoolEntry, now time.Time) (level int, until time.Time, backedOff bool) {
	w := DriftWindowOf(e)
	if w.Level == 0 || !now.Before(w.Until) {
		return 0, time.Time{}, false
	}
	return w.Level, w.Until, true
}

type nodePoolIntent[V any] = state.Intent[string, *v1.NodePool, NodePoolFields, NodePoolIntent, V]

// nodePoolReader is the NodePool store's Reader.
type nodePoolReader = state.Reader[string, *v1.NodePool, NodePoolFields, NodePoolIntent]

// driftHold is the Derivation of a NodePool's held-only drift field: a Derive of the NodePool store onto itself that no
// NodePool contributes to, so that only its holds, at most one per NodePool, held for the NodePool by its name, set it.
type driftHold[V any] = state.Derivation[string, string, *v1.NodePool, NodePoolFields, NodePoolIntent, state.Value[V]]

// deriveDriftHold builds a held-only drift field of the NodePool store. No NodePool contributes to it, so nothing
// covers its holds: each ends on its release, at its TTL, with its NodePool, or once another UID replaces it.
func deriveDriftHold[V any](store *nodePoolStore, field func(*NodePoolFields) *V) *driftHold[V] {
	return state.Derive(store.Reader, store, func(string, NodePoolEntry) string { return "" },
		func(string, NodePoolEntry) state.Value[V] { return state.Value[V]{} }, field, state.FromObject())
}

// DriftBackoffs holds the drift back-off of the NodePools, for disruption, its one writer: each NodePool's back-off,
// held until it's reset, and its window, held until it ends. Each write is a Reserve whose admit accepts only the
// NodePool it was computed for, by its UID, and only while what it was computed from is still held, a compare-and-swap,
// so that of two writers computing from the same read only one applies. It reads the NodePools' entries through their
// Reader.
type DriftBackoffs struct {
	nodePoolReader
	backoffs *driftHold[DriftBackoff]
	windows  *driftHold[DriftWindow]
}

func newDriftBackoffs(n *NodePools) *DriftBackoffs {
	return &DriftBackoffs{
		nodePoolReader: n.Reader,
		backoffs:       deriveDriftHold(n.store, func(f *NodePoolFields) *DriftBackoff { return &f.DriftBackoff }),
		windows:        deriveDriftHold(n.store, func(f *NodePoolFields) *DriftWindow { return &f.DriftWindow }),
	}
}

// Arm holds window on the NodePool for ttl on the store's clock, window.Until being when that ends, if the NodePool is
// still the one of uid and its back-off is still read, the back-off the window was computed from. It returns whether it
// held it. A window it holds replaces the NodePool's window.
func (h *DriftBackoffs) Arm(nodePoolName string, uid types.UID, read DriftBackoff, window DriftWindow, ttl time.Duration) bool {
	_, _, ok := h.windows.Reserve(nodePoolName, []string{nodePoolName},
		func(state.Value[DriftWindow], bool) state.Value[DriftWindow] {
			return state.Value[DriftWindow]{V: window}
		},
		ttl, nil, func(_ string, e NodePoolEntry) bool {
			return e.Object != nil && e.Object.UID == uid && DriftBackoffOf(e).Equal(read)
		})
	return ok
}

// Record holds backoff on the NodePool until it's reset, if the NodePool is still the one of uid and window, the window
// Arm held for this back-off, still holds. It returns whether it held it.
func (h *DriftBackoffs) Record(nodePoolName string, uid types.UID, window DriftWindow, backoff DriftBackoff) bool {
	_, _, ok := h.backoffs.Reserve(nodePoolName, []string{nodePoolName},
		func(state.Value[DriftBackoff], bool) state.Value[DriftBackoff] {
			return state.Value[DriftBackoff]{V: backoff}
		},
		0, nil, func(_ string, e NodePoolEntry) bool {
			return e.Object != nil && e.Object.UID == uid && DriftWindowOf(e).Equal(window)
		})
	return ok
}

// Reset ends the NodePool's back-off and then its window, whatever they are. A failure read between the two sees the
// window still holding, and records nothing.
func (h *DriftBackoffs) Reset(nodePoolName string) {
	h.backoffs.Release(nodePoolName)
	h.windows.Release(nodePoolName)
}
