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

package hydration

import "sigs.k8s.io/controller-runtime/pkg/source"

// NodeClasses is the source Register wakes on, which wakes the controller for a NodeClaim, for tests to start on a
// queue.
func (c *Controller) NodeClasses() source.SyncingSource { return c.nodeClasses() }

// NodeLabels is the source Register wakes a NodeClaim on when its Node's NodeClass labels change, for tests to start on
// a queue.
func (c *Controller) NodeLabels() source.SyncingSource { return c.nodeLabels() }
