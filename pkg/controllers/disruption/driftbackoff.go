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
	"fmt"
	"math/rand"
	"time"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/serrors"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

const (
	// driftBackoffBaseDelay is the first back-off window applied to a NodePool after its first unrecoverable drift
	// replacement failure. Each failure after a window ends doubles it, up to driftBackoffMaxDelay.
	driftBackoffBaseDelay = 1 * time.Minute
	// driftBackoffMaxDelay is the ceiling on the back-off window, before jitter.
	driftBackoffMaxDelay = 10 * time.Minute
	// driftBackoffFailAttempts is how many times Fail reads the back-off again after another write of it refused its
	// own. Each refusal is another write that applied, after which Fail reads a window that holds, and does nothing.
	driftBackoffFailAttempts = 5
)

// DriftBackoff backs off drift disruption for a NodePool whose drift replacements fail. A NodePool is skipped by drift
// candidate selection while its window holds, so it stops monopolizing the single drift command each pass and stops
// burning launch attempts. Once the window ends the NodePool is eligible again; a successful replacement resets it, and
// a failure doubles the window, with jitter, up to the maximum. It holds the back-off on each NodePool's entry, through
// DriftBackoffs, so it goes with the NodePool: the back-off's level, held until it's reset, and its window, held until
// its end, when the store expires it. A window arming or expiring notifies the NodePool's entry, which wakes the
// disruption controller.
//
// It's DriftBackoffs' one writer: the queue records drift outcomes through it, and the controller resets the NodePools
// that have no drifted NodeClaims left. A failure reads the NodePool's entry and computes the next back-off from it, and
// each of its holds admits only while what it read is still held, so that of failures read together only one applies.
// See designs/drift-per-nodepool-backoff.md.
type DriftBackoff struct {
	// nodePools are the NodePools' entries the back-offs are held on, and backoffs holds the back-off's level and its
	// window, bound by the queue's Register, which claims their holds.
	nodePools nodepool.Reader
	backoffs  *nodepool.DriftBackoffs
	clock     clock.Clock
	base      time.Duration
	max       time.Duration
	maxLevel  int
}

// NewDriftBackoff returns the drift back-off of the NodePools nodePools holds, which the queue's Register binds to the
// holds it claims.
func NewDriftBackoff(clk clock.Clock, nodePools nodepool.Reader) *DriftBackoff {
	return &DriftBackoff{
		nodePools: nodePools,
		clock:     clk,
		base:      driftBackoffBaseDelay,
		max:       driftBackoffMaxDelay,
		maxLevel:  saturationLevel(driftBackoffBaseDelay, driftBackoffMaxDelay),
	}
}

// Fail records an unrecoverable drift replacement failure for the NodePool, and arms or escalates its back-off window.
// It returns whether it did. A failure of an attempt started before the last failure that armed the window is ignored,
// even if it completes after that window ends, as is one while the window holds, or for a NodePool that's gone or was
// replaced under its name. It holds the window at the escalated level, while the back-off is still the one it read, and
// then the level, while the window is still the one it held: a compare-and-swap each. A failure another one refused
// reads the back-off again, since its caller, the queue, has completed the command, and finds the other's window
// holding. It returns true only once it held the level, and false with an error once its attempts run out.
func (b *DriftBackoff) Fail(nodePool *v1.NodePool, attemptStartedAt time.Time) (bool, error) {
	for range driftBackoffFailAttempts {
		e, ok := b.nodePools.Get(nodePool.Name, client.UnsafeDisableDeepCopy)
		if !ok || e.Object.UID != nodePool.UID {
			return false, nil
		}
		now := b.clock.Now()
		current := nodepool.DriftBackoffOf(e)
		if !current.LastFailure.IsZero() && !attemptStartedAt.After(current.LastFailure) {
			return false, nil
		}
		if _, _, backedOff := nodepool.DriftBackoffAt(e, now); backedOff {
			return false, nil
		}
		level := min(current.Level+1, b.maxLevel)
		ttl := b.jitteredWindow(level)
		window := nodepool.DriftWindow{Level: level, Until: now.Add(ttl)}
		// The window is held before the level: a level that's refused leaves a window with no level, which is harmless.
		if !b.backoffs.Arm(nodePool.Name, nodePool.UID, current, window, ttl) {
			continue
		}
		if b.backoffs.Record(nodePool.Name, nodePool.UID, window, nodepool.DriftBackoff{Level: level, LastFailure: now}) {
			return true, nil
		}
	}
	return false, serrors.Wrap(fmt.Errorf("drift back-off changed on every attempt"), "NodePool", klog.KObj(nodePool), "attempts", driftBackoffFailAttempts)
}

// bind holds the back-offs through backoffs and windows, the holds of nodepool.Fields.DriftBackoff and
// nodepool.Fields.DriftWindow the queue claimed.
func (b *DriftBackoff) bind(backoffs *state.Holds[string, string, *v1.NodePool, nodepool.Derived, nodepool.DriftBackoff],
	windows *state.Holds[string, string, *v1.NodePool, nodepool.Derived, nodepool.DriftWindow]) {
	b.backoffs = nodepool.NewDriftBackoffs(b.nodePools, backoffs, windows)
}

// Reset returns the NodePool to healthy, after a successful drift replacement, whatever its back-off: it ends the
// back-off and its window.
func (b *DriftBackoff) Reset(nodePoolName string) {
	b.backoffs.Reset(nodePoolName)
}

// ResetUndrifted resets the back-off, with its level, and its window, of every NodePool that has no drifted NodeClaim
// left that isn't deleting, so that its next drift starts over. A reset ends what the NodePool holds when it runs,
// whatever that is, so a failure recorded between the read and the reset is reset too: the NodePool has no drifted
// NodeClaim for it to back off. A NodeClaim that drifts between them doesn't stop it, since Drifted is derived, so the
// reset holds and the NodePool's next failure starts over from the first level.
func (b *DriftBackoff) ResetUndrifted() {
	for name, e := range b.nodePools.List(client.UnsafeDisableDeepCopy) {
		if nodepool.DriftBackoffOf(e).Level == 0 || e.Derived.Drifted != 0 {
			continue
		}
		b.backoffs.Reset(name)
	}
}

// Get returns the NodePool's back-off level, the end of its window, and whether its window holds now. A level of 0 is
// a healthy NodePool.
func (b *DriftBackoff) Get(nodePool *v1.NodePool) (level int, until time.Time, backedOff bool) {
	e, ok := b.nodePools.Get(nodePool.Name, client.UnsafeDisableDeepCopy)
	if !ok || e.Object.UID != nodePool.UID {
		return 0, time.Time{}, false
	}
	_, until, backedOff = nodepool.DriftBackoffAt(e, b.clock.Now())
	return nodepool.DriftBackoffOf(e).Level, until, backedOff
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

// resetUndriftedNodePoolBackoffs resets the back-off of every NodePool with no drifted NodeClaim left.
func resetUndriftedNodePoolBackoffs(ctx context.Context, backoff *DriftBackoff) {
	if !driftBackoffEnabled(ctx, backoff) {
		return
	}
	backoff.ResetUndrifted()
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
