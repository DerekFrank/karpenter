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

package expectations

import (
	"github.com/awslabs/operatorpkg/state"
	. "github.com/onsi/ginkgo/v2" //nolint:revive
	. "github.com/onsi/gomega"    //nolint:revive
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/diff"
)

// ExpectStoreObjectUnchangedBy reads key's object from r, calls f, such as a reconcile that patches the object, and
// expects the object r held before f to be as it was: every reader shares a store's object, so a controller changes
// and writes only a DeepCopy of it. f may replace the store's object, as a write through the overlay does.
func ExpectStoreObjectUnchangedBy[K comparable, O interface{ DeepCopy() O }, D, N any](r state.Reader[K, O, D, N], key K, f func()) {
	GinkgoHelper()
	var held O
	Eventually(func(g Gomega) {
		e, ok := r.Get(key)
		g.Expect(ok).To(BeTrue(), "expected %v in the store", key)
		held = e.Object
	}).Should(Succeed())
	want := held.DeepCopy()
	f()
	Expect(equality.Semantic.DeepEqual(held, want)).To(BeTrue(), "the store's object of %v changed (-before +after):\n%s", key, diff.Diff(want, held))
}
