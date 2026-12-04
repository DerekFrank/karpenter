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
	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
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

// nodePoolReader is the NodePool store's Reader, which each NodePool intent handle reads the entries it writes through.
type nodePoolReader = state.Reader[string, *v1.NodePool, NodePoolFields, NodePoolIntent]

// DriftBackoffs is the handle of the drift back-off on NodePools, DriftBackoff, which disruption, its one writer,
// holds. Its window is the DriftWindows handle's: the window lapses at its end, and the back-off holds after it so
// that the next failure escalates. The handle reads the NodePools' entries it writes: each write reads a NodePool's
// entry, computes the next value from it and Updates it, which conflicts if the NodePool or the back-off changed since
// the read.
type DriftBackoffs struct {
	nodePoolReader
	intent *nodePoolIntent[DriftBackoff]
}

func newDriftBackoffs(n *NodePools) *DriftBackoffs {
	return &DriftBackoffs{
		nodePoolReader: n.Reader,
		intent:         intent.New(n.store, intent.NodePoolResource, metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField, driftBackoffOf),
	}
}

func driftBackoffOf(i *NodePoolIntent) *state.Intended[DriftBackoff] { return &i.DriftBackoff }

// Update writes e's drift back-off to the NodePool's entry, if neither the NodePool nor its back-off changed since e was
// read, as state.Intent's Update does: it returns a Conflict error if one did, and a NotFound error for a NodePool
// that's gone.
func (h *DriftBackoffs) Update(nodePoolName string, e *NodePoolEntry) error {
	return h.intent.Update(nodePoolName, e)
}

// Reset clears the NodePool's back-off, whatever it is: it writes the zero value with a Get and an Update, again on a
// conflict, since the disruption queue resets it as it completes a command. It returns a Conflict error once its
// retries run out.
func (h *DriftBackoffs) Reset(nodePoolName string) error {
	return intent.Write(h.nodePoolReader, h.intent, driftBackoffOf, metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField,
		nodePoolName, state.Intended[DriftBackoff]{})
}

// DriftWindows is the handle of the drift back-off windows on NodePools, DriftWindow, which disruption, its one writer,
// holds, written after the back-off's level in DriftBackoffs. A window, at its level, lapses at its Until. The handle
// reads the NodePools' entries it writes, as DriftBackoffs does.
type DriftWindows struct {
	nodePoolReader
	intent *nodePoolIntent[int]
}

func newDriftWindows(n *NodePools) *DriftWindows {
	return &DriftWindows{
		nodePoolReader: n.Reader,
		intent:         intent.New(n.store, intent.NodePoolResource, metrics.NodePoolIntentStore, metrics.DriftWindowIntentField, driftWindowOf),
	}
}

func driftWindowOf(i *NodePoolIntent) *state.Intended[int] { return &i.DriftWindow }

// Update writes e's drift back-off window to the NodePool's entry, as DriftBackoffs.Update writes its back-off.
func (h *DriftWindows) Update(nodePoolName string, e *NodePoolEntry) error {
	return h.intent.Update(nodePoolName, e)
}

// Reset clears the NodePool's window, whatever it is, as DriftBackoffs.Reset clears its back-off.
func (h *DriftWindows) Reset(nodePoolName string) error {
	return intent.Write(h.nodePoolReader, h.intent, driftWindowOf, metrics.NodePoolIntentStore, metrics.DriftWindowIntentField, nodePoolName, state.Intended[int]{})
}
