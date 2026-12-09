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

package nodeclass

import (
	"testing"

	"github.com/awslabs/operatorpkg/state/statetest"
)

// TestContributions checks the laws of a NodeClass's Generation, which sets its field, from the zero field.
func TestContributions(t *testing.T) {
	statetest.ExpectContribution(t, Generation(0), Generation(1), Generation(2))
}
