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

// Package statetest checks the state primitives' contracts in tests.
package statetest

import (
	"k8s.io/apimachinery/pkg/api/equality"
)

// TB is the part of testing.TB the checks use, so that they take a *testing.T and Ginkgo's GinkgoT() alike.
type TB interface {
	Helper()
	Errorf(format string, args ...any)
}

// Contribution is state.Contribution, restated so that pkg/state's own tests can use ExpectContribution.
type Contribution[F, C any] interface {
	Update(fields F, prev C) F
	Equal(C) bool
	Covers(provisional C) bool
}

// ExpectContribution checks that prev and next keep the laws state.Contribution states, on fields that start as base:
// each is Equal to itself, two that are Equal update the fields alike, the zero contribution adds nothing, the zero contribution's Update takes out what Update from zero added for each of
// prev and next, and next.Update in place of prev equals the zero contribution's Update taking prev out, then
// next.Update from zero. Running the zero contribution's Update on each of them catches one that reads its own fields
// as the receiver. Fields compare semantically, so a nil and an empty map are equal, as are equal quantities.
func ExpectContribution[F any, C Contribution[F, C]](t TB, base F, prev, next C) {
	t.Helper()
	ExpectContributionWith(t, func(a, b F) bool { return equality.Semantic.DeepEqual(a, b) }, base, prev, next)
}

// ExpectContributionWith checks the laws as ExpectContribution does, comparing fields with equal, for fields that
// equality.Semantic can't compare, such as ones with unexported fields.
func ExpectContributionWith[F any, C Contribution[F, C]](t TB, equal func(a, b F) bool, base F, prev, next C) {
	t.Helper()
	var zero C
	if got := zero.Update(base, zero); !equal(got, base) {
		t.Errorf("zero Update from zero = %+v, want the fields it started from, %+v", got, base)
	}
	for _, c := range []C{prev, next} {
		if got := zero.Update(c.Update(base, zero), c); !equal(got, base) {
			t.Errorf("%+v: zero Update after Update from zero = %+v, want the fields it started from, %+v", c, got, base)
		}
	}
	withPrev := prev.Update(base, zero)
	if got, want := next.Update(withPrev, prev), next.Update(zero.Update(withPrev, prev), zero); !equal(got, want) {
		t.Errorf("%+v replacing %+v: Update = %+v, want what the zero Update then Update from zero gives, %+v", next, prev, got, want)
	}
	for _, c := range []C{zero, prev, next} {
		if !c.Equal(c) {
			t.Errorf("%+v: Equal to itself = false, want true", c)
		}
	}
	if prev.Equal(next) {
		if a, b := prev.Update(base, zero), next.Update(base, zero); !equal(a, b) {
			t.Errorf("%+v Equal %+v, but their Updates from zero differ, %+v and %+v", prev, next, a, b)
		}
	}
}
