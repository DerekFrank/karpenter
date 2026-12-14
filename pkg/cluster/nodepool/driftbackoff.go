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

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// DriftBackoff is a NodePool's drift replacement back-off: how far it has escalated, the end of its window, and the
// last failure that armed or escalated it. It's a note on the NodePool's entry with no Until, which each failure folds
// in (DriftFailure): disruption resets it once a drift replacement succeeds or the NodePool has no drifted NodeClaims
// left, and it ends with the NodePool, or once another UID replaces it. Its window holds until WindowUntil, which a
// reader compares with now (DriftBackoffAt): nothing expires it, and the level outlives it.
//
// +state:equal
type DriftBackoff struct {
	// Level is how many failures armed or escalated the back-off since it was last reset, up to the level whose window
	// saturates.
	Level int
	// WindowUntil is when the window the last failure armed ends.
	WindowUntil time.Time
	// LastFailure is when the last failure that armed or escalated the back-off was recorded.
	LastFailure time.Time
}

// DriftFailure is a drift replacement failure, folded into its NodePool's DriftBackoff under the store's lock: At, when
// it failed, Started, when its attempt started, Frac, the jitter of its window, drawn before the Jot, and Max, the level
// whose window saturates. The zero DriftFailure resets the back-off.
//
// +state:equal
type DriftFailure struct {
	At      time.Time
	Started time.Time
	Frac    float64
	Max     int
}

// Update folds x into field: nothing while field's window holds at x.At, or for an attempt that started before
// field's last failure, which belongs to the burst that failure armed the window for; and otherwise the next level, up
// to x.Max, and its jittered window from x.At. The zero DriftFailure resets the back-off.
func (x DriftFailure) Update(field DriftBackoff, _ DriftFailure) DriftBackoff {
	if x.Equal(DriftFailure{}) {
		return DriftBackoff{}
	}
	if x.At.Before(field.WindowUntil) || !field.LastFailure.IsZero() && !x.Started.After(field.LastFailure) {
		return field
	}
	level := min(field.Level+1, x.Max)
	return DriftBackoff{Level: level, WindowUntil: x.At.Add(JitteredDriftWindow(level, x.Frac)), LastFailure: x.At}
}

const (
	// DriftBackoffBaseDelay is the first back-off window applied to a NodePool after its first unrecoverable drift
	// replacement failure. Each failure after a window ends doubles it, up to DriftBackoffMaxDelay.
	DriftBackoffBaseDelay = 1 * time.Minute
	// DriftBackoffMaxDelay is the ceiling on the back-off window, before jitter.
	DriftBackoffMaxDelay = 10 * time.Minute
)

// DriftWindow returns the back-off window for a level, before jitter: DriftBackoffBaseDelay doubled for each level after
// the first, up to DriftBackoffMaxDelay.
func DriftWindow(level int) time.Duration {
	shift := max(level-1, 0)
	if shift >= 63 {
		return DriftBackoffMaxDelay
	}
	scaled := DriftBackoffBaseDelay << shift
	if scaled <= 0 || scaled >= DriftBackoffMaxDelay {
		return DriftBackoffMaxDelay
	}
	return scaled
}

// JitteredDriftWindow is the level's window with equal jitter at frac, in [0, 1): w/2 + frac of w/2, in [w/2, w),
// which keeps half the window while spreading out NodePools that fail at the same instant.
func JitteredDriftWindow(level int, frac float64) time.Duration {
	w := DriftWindow(level)
	half := w / 2
	if half <= 0 {
		return w
	}
	return half + time.Duration(frac*float64(half))
}

// DriftSaturationLevel returns the smallest level, from 1, whose window before jitter reaches DriftBackoffMaxDelay, so
// that the level stops growing once the window saturates.
func DriftSaturationLevel() int {
	level := 1
	for level < 63 {
		if DriftBackoffBaseDelay<<(level-1) >= DriftBackoffMaxDelay {
			break
		}
		level++
	}
	return level
}

// DriftBackoffOf returns the NodePool's drift back-off, noted until it's reset: its level is 0 for a healthy NodePool.
func DriftBackoffOf(e Entry) DriftBackoff { return e.Notes.DriftBackoff }

// DriftBackoffAt returns the NodePool's drift back-off window at now: its level, its end, and whether it holds then. A
// window holds until its WindowUntil, and reads as ended from then on.
func DriftBackoffAt(e Entry, now time.Time) (level int, until time.Time, backedOff bool) {
	b := DriftBackoffOf(e)
	if b.Level == 0 || !now.Before(b.WindowUntil) {
		return 0, time.Time{}, false
	}
	return b.Level, b.WindowUntil, true
}

// DriftBackoffs notes the drift back-off of the NodePools, for disruption, its one writer: each failure is a Jot of a
// DriftFailure, which folds it into the NodePool's back-off under the store's lock, so that of failures read together
// only one escalates it, and a reset is a Jot of the zero DriftFailure. It reads the NodePools' entries through their
// Reader.
type DriftBackoffs struct {
	Reader
	notes *state.Notetaker[string, *v1.NodePool, Derived, Notes, DriftBackoff, DriftFailure]
}

// NewDriftBackoffs returns the handle of the drift back-offs, which reads nodePools and notes their DriftBackoff through
// notes, Writers.DriftBackoff: a note field, so each note ends when it's reset, with its NodePool, or once another UID
// replaces it.
func NewDriftBackoffs(nodePools Reader, notes *state.Notetaker[string, *v1.NodePool, Derived, Notes, DriftBackoff, DriftFailure]) *DriftBackoffs {
	return &DriftBackoffs{Reader: nodePools, notes: notes}
}

// Fail folds failure into the NodePool's back-off, and returns the back-off it noted, and whether the NodePool is in the
// store. Whether failure escalated it is whether the back-off's window is the one failure's Frac draws at its level.
func (h *DriftBackoffs) Fail(nodePoolName string, failure DriftFailure) (DriftBackoff, bool) {
	return h.notes.Jot(nodePoolName, failure)
}

// Reset ends the NodePool's back-off, whatever it is.
func (h *DriftBackoffs) Reset(nodePoolName string) {
	h.notes.Jot(nodePoolName, DriftFailure{})
}
