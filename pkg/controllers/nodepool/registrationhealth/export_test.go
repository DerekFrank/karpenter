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

package registrationhealth

import "sigs.k8s.io/controller-runtime/pkg/source"

// Registrations is the NodePool source Register wakes on, for tests to start on a queue.
func (c *Controller) Registrations() source.SyncingSource { return c.registrations() }

// Writes is the NodePool source Register wakes on when something else changes what the controller writes, for tests
// to start on a queue.
func (c *Controller) Writes() source.SyncingSource { return c.writes() }

// NodeClassSpecs are the NodeClass sources, one per kind, Register wakes the NodePools of a NodeClass on, for tests to
// start on a queue.
func (c *Controller) NodeClassSpecs() []source.SyncingSource { return c.nodeClassSpecs() }
