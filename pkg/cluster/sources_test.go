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

package cluster

import (
	"context"
	"sync"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

// sourcesOf are the Objects each store follows, by the store's wrapper, such as *NodeClaims.
var sourcesOf sync.Map

// newState builds cluster state over statetest.Sources, as New does over the overlay client, without an API server,
// for the exceptions pkg/state/AGENTS.md's Testing section lists: each object store follows statetest.Objects, which a
// spec fills with Put and Remove on the store's wrapper. Every write applies, with each Derive of it, before Put
// returns.
func newState(ctx context.Context, clk clock.Clock, cloudProvider cloudprovider.CloudProvider, opts ...option.Function[Options]) State {
	srcs := statetest.NewSources()
	s := New(ctx, clk, nil, cloudProvider, append(opts, WithSources(func(obj client.Object) state.Newest { return srcs.For(obj) }))...)
	registerSources(s, srcs)
	return s
}

// registerSources records srcs as what each of s's stores follows, for Put and Remove.
func registerSources(s State, srcs *statetest.Sources) {
	for _, wrapper := range []any{s.NodeClaims, s.Nodes, s.Pods, s.csiNodes, s.NodePools, s.CapacityQuotas} {
		sourcesOf.Store(wrapper, srcs)
	}
}

func sources(wrapper any) *statetest.Sources {
	srcs, ok := sourcesOf.Load(wrapper)
	if !ok {
		panic("the store wasn't built by newState")
	}
	return srcs.(*statetest.Sources)
}

// Put shows the NodeClaim store a version of the NodeClaim, as its source would.
func (n *NodeClaims) Put(nodeClaim *v1.NodeClaim) { sources(n).Put(nodeClaim) }

// Remove shows the NodeClaim store that the NodeClaim named name is gone, as its source would.
func (n *NodeClaims) Remove(name string) {
	sources(n).Remove(&v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}})
}

// putNode shows the Node store a version of the Node, as its source would.
func putNode(n *node.Store, obj *corev1.Node) { sources(n).Put(obj) }

// removeNode shows the Node store that the Node named name is gone, as its source would.
func removeNode(n *node.Store, name string) {
	sources(n).Remove(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
}

func (n *NodePools) Put(nodePool *v1.NodePool) { sources(n).Put(nodePool) }

// Put shows the CapacityQuota store a version of the CapacityQuota, as its source would, and enforces it, as the
// quota controller would on the store's change.
func (s *CapacityQuotas) Put(capacityQuota *autoscalingv1beta1.CapacityQuota) {
	sources(s).Put(capacityQuota)
	lo.Must0(s.enforcement.Enforce(capacityQuota.Name))
}
