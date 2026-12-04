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

package disruption

import (
	"context"
	"math/rand"
	"time"

	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/state"
)

const (
	// driftBackoffBaseDelay is the first back-off window applied to a NodePool after its first unrecoverable drift
	// replacement failure. Each failure after a window ends doubles it, up to driftBackoffMaxDelay.
	driftBackoffBaseDelay = 1 * time.Minute
	// driftBackoffMaxDelay is the ceiling on the back-off window, before jitter.
	driftBackoffMaxDelay = 10 * time.Minute
)

// DriftBackoff backs off drift disruption for a NodePool whose drift replacements fail. A NodePool is skipped by drift
// candidate selection while its window holds, so it stops monopolizing the single drift command each pass and stops
// burning launch attempts. Once the window ends the NodePool is eligible again; a successful replacement resets it, and
// a failure doubles the window, with jitter, up to the maximum. It keeps the back-off as intent on each NodePool's
// entry, through the DriftBackoffs and DriftWindows handles, so it goes with the NodePool: the back-off's level, which
// holds until it's reset, and its window, which the store lapses at its end. A window arming or lapsing notifies the
// NodePool's entry, which wakes the disruption controller.
//
// It's the handles' one writer: the queue records drift outcomes through it, and the controller resets the NodePools
// that have no drifted NodeClaims left. Each write reads the NodePool's entry, computes the next back-off from it and
// Updates it, which conflicts if another write of the back-off, or a new NodePool, came between. See
// designs/drift-per-nodepool-backoff.md.
type DriftBackoff struct {
	// backoffs and windows are the handles of the back-off's level and of its window, which read the NodePools'
	// entries they write.
	backoffs *karpentercluster.DriftBackoffs
	windows  *karpentercluster.DriftWindows
	clock    clock.Clock
	base     time.Duration
	max      time.Duration
	maxLevel int
}

// NewDriftBackoff returns the drift back-off of the NodePools, kept through the backoffs and windows handles.
func NewDriftBackoff(clk clock.Clock, backoffs *karpentercluster.DriftBackoffs, windows *karpentercluster.DriftWindows) *DriftBackoff {
	return &DriftBackoff{
		backoffs: backoffs,
		windows:  windows,
		clock:    clk,
		base:     driftBackoffBaseDelay,
		max:      driftBackoffMaxDelay,
		maxLevel: saturationLevel(driftBackoffBaseDelay, driftBackoffMaxDelay),
	}
}

// Fail records an unrecoverable drift replacement failure for the NodePool, and arms or escalates its back-off window.
// It returns whether it did. A failure of an attempt started before the last failure that armed the window is ignored,
// even if it completes after that window ends, as is one while the window holds, or for a NodePool that's gone or was
// replaced under its name. It writes the window at the escalated level, then the level, two writes that each retry a
// conflict, since its caller, the queue, has completed the command. The level is written only while the window it wrote
// holds. It returns true only once it recorded the level, and false with any error: a conflict only once a write's
// retries run out.
func (b *DriftBackoff) Fail(nodePool *v1.NodePool, attemptStartedAt time.Time) (bool, error) {
	var window state.Intended[int]
	var now time.Time
	err := karpentercluster.RetryOnConflict(metrics.NodePoolIntentStore, metrics.DriftWindowIntentField, func() error {
		window = state.Intended[int]{}
		e, ok := b.windows.Get(nodePool.Name)
		if !ok || e.Object.UID != nodePool.UID {
			return nil
		}
		now = b.clock.Now()
		current := e.Intent.DriftBackoff.Value
		if !current.LastFailure.IsZero() && !attemptStartedAt.After(current.LastFailure) {
			return nil
		}
		if _, _, backedOff := karpentercluster.DriftBackoffAt(e, now); backedOff {
			return nil
		}
		level := min(current.Level+1, b.maxLevel)
		// The window is written before the level: a failed level write leaves a window with no level, which is harmless.
		e.Intent.DriftWindow = state.Intended[int]{Value: level, Until: now.Add(b.jitteredWindow(level))}
		if err := b.windows.Update(nodePool.Name, &e); err != nil {
			return err
		}
		window = e.Intent.DriftWindow
		return nil
	})
	if err != nil || window.Value == 0 {
		return false, client.IgnoreNotFound(err)
	}
	recorded := false
	err = karpentercluster.RetryOnConflict(metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField, func() error {
		recorded = false
		e, ok := b.backoffs.Get(nodePool.Name)
		// The window is compared by its level and the instant it ends: a time.Time's == also compares its monotonic
		// reading and location, which a copy of the same instant needn't share.
		if !ok || e.Object.UID != nodePool.UID || e.Intent.DriftWindow.Value != window.Value || !e.Intent.DriftWindow.Until.Equal(window.Until) {
			return nil
		}
		e.Intent.DriftBackoff.Value = karpentercluster.DriftBackoff{Level: window.Value, LastFailure: now}
		if err := b.backoffs.Update(nodePool.Name, &e); err != nil {
			return err
		}
		recorded = true
		return nil
	})
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return recorded, nil
}

// Reset returns the NodePool to healthy, after a successful drift replacement, whatever its back-off: it clears the
// back-off and its window. It retries a conflict, and returns one once its retries run out.
func (b *DriftBackoff) Reset(nodePoolName string) error {
	if err := b.backoffs.Reset(nodePoolName); err != nil {
		return err
	}
	return b.windows.Reset(nodePoolName)
}

// ResetUndrifted resets the back-off, with its level, and its window, of every NodePool that has no drifted NodeClaim
// left that isn't deleting, so that its next drift starts over. Each reset reads the NodePool's entry and Updates it,
// the back-off and then the window, and returns a conflict, for the controller to requeue: a failure recorded between
// the read and the reset, or a new NodePool, conflicts. A NodeClaim that drifts between them doesn't, since Drifted is
// derived, so the reset holds and the NodePool's next failure starts over from the first level.
func (b *DriftBackoff) ResetUndrifted() error {
	for name, e := range b.backoffs.List(client.UnsafeDisableDeepCopy) {
		if e.Intent.DriftBackoff.Value.Level == 0 || e.Derived.Drifted != 0 {
			continue
		}
		e, ok := b.backoffs.Get(name)
		if !ok || e.Intent.DriftBackoff.Value.Level == 0 || e.Derived.Drifted != 0 {
			continue
		}
		e.Intent.DriftBackoff = state.Intended[karpentercluster.DriftBackoff]{}
		if err := b.backoffs.Update(name, &e); client.IgnoreNotFound(err) != nil {
			return err
		}
		if e.Intent.DriftWindow == (state.Intended[int]{}) {
			continue
		}
		e.Intent.DriftWindow = state.Intended[int]{}
		if err := b.windows.Update(name, &e); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// Get returns the NodePool's back-off level, the end of its window, and whether its window holds now. A level of 0 is
// a healthy NodePool.
func (b *DriftBackoff) Get(nodePool *v1.NodePool) (level int, until time.Time, backedOff bool) {
	e, ok := b.backoffs.Get(nodePool.Name, client.UnsafeDisableDeepCopy)

	if !ok || e.Object.UID != nodePool.UID {
		return 0, time.Time{}, false
	}
	_, until, backedOff = karpentercluster.DriftBackoffAt(e, b.clock.Now())
	return e.Intent.DriftBackoff.Value.Level, until, backedOff
}

// window returns the back-off window for a level, before jitter: base doubled for each level after the first, up to max.
func (b *DriftBackoff) window(level int) time.Duration {
	shift := max(level-1, 0)
	if shift >= 63 {
		return b.max
	}
	scaled := b.base << shift
	if scaled <= 0 || scaled >= b.max {
		return b.max
	}
	return scaled
}

// jitteredWindow is the level's window with equal jitter: uniform in [w/2, w), which keeps half the window while
// spreading out NodePools that fail at the same instant.
func (b *DriftBackoff) jitteredWindow(level int) time.Duration {
	w := b.window(level)
	half := w / 2
	if half <= 0 {
		return w
	}
	return half + time.Duration(rand.Int63n(int64(half))) //nolint:gosec // jitter does not need a cryptographic source
}

// saturationLevel returns the smallest level, from 1, whose window before jitter reaches max, so that the level stops
// growing once the window saturates.
func saturationLevel(base, max time.Duration) int {
	level := 1
	for base > 0 && level < 63 {
		if base<<(level-1) >= max {
			break
		}
		level++
	}
	return level
}

func driftBackoffEnabled(ctx context.Context, backoff *DriftBackoff) bool {
	return options.FromContext(ctx).FeatureGates.NodePoolDriftBackoff && backoff != nil
}

// resetUndriftedNodePoolBackoffs resets the back-off of every NodePool with no drifted NodeClaim left, and returns a
// reset's conflict for the controller to requeue.
func resetUndriftedNodePoolBackoffs(ctx context.Context, backoff *DriftBackoff) error {
	if !driftBackoffEnabled(ctx, backoff) {
		return nil
	}
	return backoff.ResetUndrifted()
}

// initDriftBackoffMetrics registers a zero-valued back-off counter for each NodePool so the metric is visible (at 0)
// for healthy pools rather than being absent until the first back-off. Add(0) is idempotent: it only ensures the
// series exists and never clobbers an incremented value.
func initDriftBackoffMetrics(ctx context.Context, backoff *DriftBackoff, nodePoolNames ...string) {
	if !driftBackoffEnabled(ctx, backoff) {
		return
	}
	for _, nodePoolName := range nodePoolNames {
		DriftBackoffsTotal.Add(0, map[string]string{metrics.NodePoolLabel: nodePoolName})
	}
}

// isDriftBackedOff reports whether the NodePool is backed off after repeated unrecoverable drift replacement failures,
// publishing an event when it is.
func isDriftBackedOff(ctx context.Context, backoff *DriftBackoff, recorder events.Recorder, nodePool *v1.NodePool) bool {
	if !driftBackoffEnabled(ctx, backoff) {
		return false
	}
	level, until, backedOff := backoff.Get(nodePool)
	if backedOff {
		recorder.Publish(disruptionevents.NodePoolDriftBackoff(nodePool, until, level))
	}
	return backedOff
}
