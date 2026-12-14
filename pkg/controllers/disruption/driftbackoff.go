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

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
)

// DriftBackoff backs off drift disruption for a NodePool whose drift replacements fail. A NodePool is skipped by drift
// candidate selection while its window holds, so it stops monopolizing the single drift command each pass and stops
// burning launch attempts. Once the window ends the NodePool is eligible again; a successful replacement resets it, and
// a failure doubles the window, with jitter, up to the maximum. It notes the back-off on each NodePool's entry, through
// DriftBackoffs, so it goes with the NodePool: its level and the end of its window, in one note, until it's reset. A
// failure arming the window notifies the NodePool's entry, which wakes the disruption controller, and the controller
// requeues itself at the earliest window's end (nextDriftWindowEnd), since nothing expires a window.
//
// It's DriftBackoffs' one writer: the queue records drift outcomes through it, and the controller resets the NodePools
// that have no drifted NodeClaims left. A failure is folded into the back-off under the store's lock (nodepool.DriftFailure),
// so of failures read together only one escalates it. See designs/drift-per-nodepool-backoff.md.
type DriftBackoff struct {
	// nodePools are the NodePools' entries the back-offs are noted on, and backoffs notes them.
	nodePools nodepool.Reader
	backoffs  *nodepool.DriftBackoffs
	clock     clock.Clock
	maxLevel  int
}

// NewDriftBackoff returns the drift back-off of the NodePools nodePools holds, noted through notes,
// nodepool.Writers.DriftBackoff.
func NewDriftBackoff(clk clock.Clock, nodePools nodepool.Reader,
	notes *state.Notetaker[string, *v1.NodePool, nodepool.Derived, nodepool.Notes, nodepool.DriftBackoff, nodepool.DriftFailure]) *DriftBackoff {
	return &DriftBackoff{
		nodePools: nodePools,
		backoffs:  nodepool.NewDriftBackoffs(nodePools, notes),
		clock:     clk,
		maxLevel:  nodepool.DriftSaturationLevel(),
	}
}

// Fail records an unrecoverable drift replacement failure for the NodePool, and arms or escalates its back-off window.
// It returns whether it did. A failure of an attempt started before the last failure that armed the window is ignored,
// even if it completes after that window ends, as is one while the window holds, or for a NodePool that's gone or was
// replaced under its name. The failure is folded into the back-off under the store's lock, so of failures read together
// only one escalates it; it escalated it if the window it noted is the one its own jitter draws.
func (b *DriftBackoff) Fail(nodePool *v1.NodePool, attemptStartedAt time.Time) bool {
	e, ok := b.nodePools.Get(nodePool.Name)
	if !ok || e.Object.UID != nodePool.UID {
		return false
	}
	now := b.clock.Now()
	frac := rand.Float64() //nolint:gosec // jitter does not need a cryptographic source
	noted, ok := b.backoffs.Fail(nodePool.Name, nodepool.DriftFailure{At: now, Started: attemptStartedAt, Frac: frac, Max: b.maxLevel})
	if !ok {
		return false
	}
	return noted.LastFailure.Equal(now) && noted.WindowUntil.Equal(now.Add(nodepool.JitteredDriftWindow(noted.Level, frac)))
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
	for name, e := range b.nodePools.List() {
		if nodepool.DriftBackoffOf(e).Level == 0 || e.Derived.Drifted != 0 {
			continue
		}
		b.backoffs.Reset(name)
	}
}

// Get returns the NodePool's back-off level, the end of its window, and whether its window holds now. A level of 0 is
// a healthy NodePool.
func (b *DriftBackoff) Get(nodePool *v1.NodePool) (level int, until time.Time, backedOff bool) {
	e, ok := b.nodePools.Get(nodePool.Name)
	if !ok || e.Object.UID != nodePool.UID {
		return 0, time.Time{}, false
	}
	_, until, backedOff = nodepool.DriftBackoffAt(e, b.clock.Now())
	return nodepool.DriftBackoffOf(e).Level, until, backedOff
}

// nextWindowEnd returns how long from now the earliest drift back-off window that holds now ends, and whether one
// does, for the controller to requeue at, since nothing expires a window.
func (b *DriftBackoff) nextWindowEnd() (time.Duration, bool) {
	now := b.clock.Now()
	var next time.Duration
	found := false
	for _, e := range b.nodePools.List() {
		if _, until, backedOff := nodepool.DriftBackoffAt(e, now); backedOff && (!found || until.Sub(now) < next) {
			next, found = until.Sub(now), true
		}
	}
	return next, found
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
