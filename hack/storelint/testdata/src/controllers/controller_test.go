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

package controllers

import (
	"testing"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

// A test builds stores wherever it likes, and checks a Contribution's laws.
func TestBuildsStores(t *testing.T) {
	s := state.NewStore[string, string, int, struct{}]()
	state.Derive(s.Reader, state.NewStore[string, string, int, struct{}]())
	statetest.ExpectContribution(t, 0, tested(1), tested(2))
}

// A test calls a pkg/cluster builder wherever it likes.
func TestCallsBuilders(t *testing.T) {
	_ = cluster.NewNodePoolUsage()
	cluster.NewNodePoolUsage().DeriveHealth(nil)
}

// A test's Derive writes one field too.
func TestDerivesOneField(t *testing.T) {
	s := state.NewStore[string, string, int, struct{}]()
	state.Derive(s.Reader, state.NewStore[string, string, int, struct{}](), nil, nil, func(n *int) *int { return n }) // want `the field func of state.Derive returns its parameter, the whole Derived`
	tile := state.TileOf(s.Reader, func(string, state.Entry[string, int, struct{}]) int { return 0 })
	state.DeriveFrom(tile, state.NewStore[string, string, int, struct{}](), nil, nil, func(n *int) *int { return n }) // want `the field func of state.DeriveFrom returns its parameter, the whole Derived`
}

// A test builds cluster state over the env's sources: through expectations.NewClusterState, or with WithSources.
func TestBuildsClusterState(t *testing.T) {
	_ = cluster.New() // want `cluster.New in a test without WithSources builds cluster state over the overlay client`
	_ = cluster.New(cluster.WithSources(nil))
	_ = cluster.New(append([]cluster.Option{}, cluster.WithSources(nil))...)
	_ = cluster.New(append([]cluster.Option{})...) // want `cluster.New in a test without WithSources`
	// Options it can't see into may hold WithSources.
	var opts []cluster.Option
	_ = cluster.New(opts...)
}
