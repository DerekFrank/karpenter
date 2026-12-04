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

package storelint_test

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"sigs.k8s.io/karpenter/hack/storelint"
)

// TestStoresAreBuiltAndStartedWhereTheDesignSays checks each rule with a passing and a failing case: where stores are
// built and pkg/cluster builders called, a kind's subpackage of pkg/cluster among them, constructors that subscribe, shared stores added to the manager, held objects
// written through a client or otherwise, RequeueAfter without a deadline or a poll, Contributions without a law test, unbounded collections in a store's fields, raw stores
// exported from pkg/cluster, Derives read only as a source, intent handles built twice, Derived and Intent written
// outside their writers, claims a path drops, a Reserve's n computed from a store read, and tests that build
// cluster state without WithSources, and intent Updates of entries no Get of their key returned.
func TestStoresAreBuiltAndStartedWhereTheDesignSays(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), storelint.Analyzer, "controllers", "sigs.k8s.io/karpenter/pkg/cluster", "sigs.k8s.io/karpenter/pkg/cluster/pool",
		"sigs.k8s.io/karpenter/pkg/state")
}
