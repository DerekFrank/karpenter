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

package nodepool

import (
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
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

// Update returns b, which sets the held-only field, as a state.Value does.
func (b DriftBackoff) Update(DriftBackoff, DriftBackoff) DriftBackoff { return b }

// Covers returns whether b is a back-off.
func (b DriftBackoff) Covers(DriftBackoff) bool { return !b.Equal(DriftBackoff{}) }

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

// Update returns w, which sets the held-only field, as a state.Value does.
func (w DriftWindow) Update(DriftWindow, DriftWindow) DriftWindow { return w }

// Covers returns whether w is a window.
func (w DriftWindow) Covers(DriftWindow) bool { return !w.Equal(DriftWindow{}) }

// DriftBackoffOf returns the NodePool's drift back-off, held until it's reset: its level is 0 for a healthy NodePool.
func DriftBackoffOf(e Entry) DriftBackoff { return e.Derived.DriftBackoff }

// DriftWindowOf returns the NodePool's drift back-off window as it's held, the zero window once it ended. A decision
// reads it at an instant with DriftBackoffAt.
func DriftWindowOf(e Entry) DriftWindow { return e.Derived.DriftWindow }

// DriftBackoffAt returns the NodePool's drift back-off window at now: its level, its end, and whether it holds then. A
// window holds until its Until, at which the store expires it, and reads as ended from then on, however late the store
// expires it.
func DriftBackoffAt(e Entry, now time.Time) (level int, until time.Time, backedOff bool) {
	w := DriftWindowOf(e)
	if w.Level == 0 || !now.Before(w.Until) {
		return 0, time.Time{}, false
	}
	return w.Level, w.Until, true
}

// DriftBackoffs holds the drift back-off of the NodePools, for disruption, its one writer: each NodePool's back-off,
// held until it's reset, and its window, held until it ends. Each write is a Set whose admit accepts only the
// NodePool it was computed for, by its UID, and only while what it was computed from is still held, a compare-and-swap,
// so that of two writers computing from the same read only one applies. It reads the NodePools' entries through their
// Reader.
type DriftBackoffs struct {
	Reader
	backoffs *state.Holds[string, string, *v1.NodePool, Derived, DriftBackoff]
	windows  *state.Holds[string, string, *v1.NodePool, Derived, DriftWindow]
}

// NewDriftBackoffs returns the handle of the drift back-offs, which reads nodePools and holds their DriftBackoff and
// DriftWindow through backoffs and windows, the holds of Fields.DriftBackoff and Fields.DriftWindow its writer
// claimed: held-only fields, so nothing covers their holds, and each ends on its release, at its TTL, with its
// NodePool, or once another UID replaces it.
func NewDriftBackoffs(nodePools Reader, backoffs *state.Holds[string, string, *v1.NodePool, Derived, DriftBackoff],
	windows *state.Holds[string, string, *v1.NodePool, Derived, DriftWindow]) *DriftBackoffs {
	return &DriftBackoffs{Reader: nodePools, backoffs: backoffs, windows: windows}
}

// Arm holds window on the NodePool for ttl on the store's clock, window.Until being when that ends, if the NodePool is
// still the one of uid and its back-off is still read, the back-off the window was computed from. It returns whether it
// held it. A window it holds replaces the NodePool's window.
func (h *DriftBackoffs) Arm(nodePoolName string, uid types.UID, read DriftBackoff, window DriftWindow, ttl time.Duration) bool {
	_, ok := h.windows.Set(nodePoolName, []string{nodePoolName}, window, ttl,
		func(_ string, e Entry) bool {
			return e.Object != nil && e.Object.UID == uid && DriftBackoffOf(e).Equal(read)
		})
	return ok
}

// Record holds backoff on the NodePool until it's reset, if the NodePool is still the one of uid and window, the window
// Arm held for this back-off, still holds. It returns whether it held it.
func (h *DriftBackoffs) Record(nodePoolName string, uid types.UID, window DriftWindow, backoff DriftBackoff) bool {
	_, ok := h.backoffs.Set(nodePoolName, []string{nodePoolName}, backoff, 0,
		func(_ string, e Entry) bool {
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
