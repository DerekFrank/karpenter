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

package provisioning

import (
	"time"

	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Wakes is the source the provisioner wakes on besides its batcher, for a spec to start on a workqueue.
func (p *Provisioner) Wakes() source.SyncingSource { return p.wakes() }

// Triggers is the batcher's Source the provisioner wakes on, for a spec to start on a workqueue.
func (p *Provisioner) Triggers() source.Source { return p.batcher.Source(p.awaiting.Load) }

// CapacityWakes are the coalesced wakes on the offerings' terms and the instance types' shapes Register starts,
// coalesced to one a period, timed by clk, for a spec to start on a workqueue.
func (p *Provisioner) CapacityWakes(period time.Duration, clk clock.WithDelayedExecution) source.SyncingSource {
	return p.capacityWakes(period, clk)
}
