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

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
)

// DriftBackoff is a NodePool's drift replacement back-off, intent on its entry: how far it has escalated, and the last
// failure that armed or escalated it. It never lapses: disruption resets it once a drift replacement succeeds or the
// NodePool has no drifted NodeClaims left, and it goes once the NodePool does. Its window is DriftWindow.
type DriftBackoff struct {
	// Level is how many failures armed or escalated the back-off since it was last reset, up to the level whose window
	// saturates.
	Level int
	// LastFailure is when the last failure that armed or escalated the back-off was recorded.
	LastFailure time.Time
}

// DriftBackoffAt returns the NodePool's drift back-off window at now: its level, its end, and whether it holds then. A
// window holds until its Until, at which the store lapses it.
func DriftBackoffAt(e NodePoolEntry, now time.Time) (level int, until time.Time, backedOff bool) {
	level, backedOff = e.Intent.DriftWindow.At(now)
	if !backedOff || level == 0 {
		return 0, time.Time{}, false
	}
	return level, e.Intent.DriftWindow.Until, true
}

type nodePoolIntent[V any] = state.Intent[string, *v1.NodePool, NodePoolFields, NodePoolIntent, V]

// DriftBackoffs is the handle of the drift back-off on NodePools and their windows, which disruption, its one writer,
// holds. Each write reads a NodePool's entry, computes the next value from it and Updates it, which conflicts if the
// NodePool or the field it writes changed since the read. The back-off and its window are two fields, written one
// after the other: the window lapses at its end, and the back-off holds after it so that the next failure escalates.
type DriftBackoffs struct {
	nodePools *NodePoolState
	backoff   *nodePoolIntent[DriftBackoff]
	window    *nodePoolIntent[int]
}

func newDriftBackoffs(n *NodePoolState) *DriftBackoffs {
	return &DriftBackoffs{
		nodePools: n,
		backoff:   newIntent(n.store, nodePoolResource, metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField, driftBackoffOf),
		window:    newIntent(n.store, nodePoolResource, metrics.NodePoolIntentStore, metrics.DriftWindowIntentField, driftWindowOf),
	}
}

func driftBackoffOf(i *NodePoolIntent) *state.Intended[DriftBackoff] { return &i.DriftBackoff }
func driftWindowOf(i *NodePoolIntent) *state.Intended[int]           { return &i.DriftWindow }

// Update writes e's drift back-off to the NodePool's entry, if neither the NodePool nor its back-off changed since e was
// read, as state.Intent's Update does: it returns a Conflict error if one did, and a NotFound error for a NodePool
// that's gone.
func (h *DriftBackoffs) Update(nodePoolName string, e *NodePoolEntry) error {
	return h.backoff.Update(nodePoolName, e)
}

// UpdateWindow writes e's drift back-off window to the NodePool's entry, as Update writes its back-off: the window, at
// its level, lapses at its Until.
func (h *DriftBackoffs) UpdateWindow(nodePoolName string, e *NodePoolEntry) error {
	return h.window.Update(nodePoolName, e)
}

// Reset clears the NodePool's back-off and its window, whatever they are: it writes the zero value of each, the
// back-off first, with a Get and an Update, again on a conflict, since the disruption queue resets them as it completes
// a command. It returns a Conflict error once a write's retries run out.
func (h *DriftBackoffs) Reset(nodePoolName string) error {
	if err := writeIntent(h.nodePools.Reader, h.backoff, driftBackoffOf, metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField,
		nodePoolName, state.Intended[DriftBackoff]{}); err != nil {
		return err
	}
	return writeIntent(h.nodePools.Reader, h.window, driftWindowOf, metrics.NodePoolIntentStore, metrics.DriftWindowIntentField, nodePoolName, state.Intended[int]{})
}
