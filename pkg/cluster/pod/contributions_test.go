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

package pod

import (
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/state/statetest"
)

// TestContributions checks the laws of the pod's values, which set their fields, from the zero field.
func TestContributions(t *testing.T) {
	at := time.Unix(1_700_000_000, 0)
	statetest.ExpectContributionWith(t, SchedulingFields.Equal, SchedulingFields{}, SchedulingFields{AckedAt: at}, SchedulingFields{AckedAt: at, DecidedAt: at.Add(time.Second), NodeClaim: "a"})
	statetest.ExpectContributionWith(t, Progress.Equal, Progress{}, Progress{Pending: true}, Progress{Pending: true, Started: true, Bound: true})
}
