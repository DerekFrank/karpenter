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

package nodeoverlay

import (
	"testing"

	"github.com/awslabs/operatorpkg/state/statetest"
)

// TestContributions checks the laws of a NodeOverlay's Validation, which sets its field, from the zero field.
func TestContributions(t *testing.T) {
	statetest.ExpectContribution(t, Validation{}, Validation{Generation: 1}, Validation{Generation: 2, Reason: "Conflict", Message: "m"})
}
