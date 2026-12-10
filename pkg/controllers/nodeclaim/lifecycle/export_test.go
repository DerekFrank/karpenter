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

package lifecycle

import "sigs.k8s.io/controller-runtime/pkg/source"

// NodeClaimChanges, NodeChanges and ResourceSliceChanges are the sources Register wakes a NodeClaim on for its own and
// its linked Node's changes, for a Node's of its providerID, and for a ResourceSlice's local to that Node, for tests to
// start on a queue.
func (c *Controller) NodeClaimChanges() source.SyncingSource { return c.nodeClaimChanges() }
func (c *Controller) NodeChanges() source.SyncingSource      { return c.nodeChanges() }
func (c *Controller) ResourceSliceChanges() source.SyncingSource {
	return c.resourceSliceChanges()
}
