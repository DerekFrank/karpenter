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

package nodeclaim

import (
	"context"
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
)

func TestNodeClaim(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "NodeClaim")
}

// harness is the NodeClaim store with what its instance type Derivations read, the NodeClasses and the instance types,
// built over statetest.Objects as cluster.New builds them, for the specs of the NodeClaim's own Derivations.
type harness struct {
	NodeClasses           *nodeclass.Store
	InstanceTypePublisher *instancetype.Publisher
	NodeClaims            *Store
}

// newHarness builds the stores over sources that haven't synced.
func newHarness(ctx context.Context, cloudProvider cloudprovider.CloudProvider) (harness, *statetest.Objects) {
	srcs := statetest.NewUnsyncedObjects()
	clk := clock.RealClock{}
	kinds := cloudProvider.GetSupportedNodeClasses()
	managed := lo.Map(kinds, func(nodeClass status.Object, _ int) schema.GroupKind { return object.GVK(nodeClass).GroupKind() })
	nodeClasses := nodeclass.New(clk, srcs.Source, kinds)
	instanceTypes := instancetype.New(ctx, nodeClasses)
	nodeClaims := New(clk, srcs.Source(&v1.NodeClaim{}), managed)
	nodeClaims.DeriveInstanceTypes(instanceTypes, nodeClasses)
	nodeClaims.DeriveLaunchCapacity()
	nodeClaims.DeriveCost(ctx)
	ginkgo.DeferCleanup(func() {
		nodeClaims.Close()
		instanceTypes.Close()
		nodeClasses.Close()
	})
	return harness{NodeClasses: nodeClasses, InstanceTypePublisher: instancetype.NewPublisher(instanceTypes, nodeclass.NewFeed(nodeClasses)),
		NodeClaims: nodeClaims}, srcs
}

// start starts the object stores, as State.Register does under the manager, marks srcs synced, and returns once they
// are.
func (h harness) start(ctx context.Context, srcs *statetest.Objects) {
	ginkgo.GinkgoHelper()
	stores := []interface{ Start(context.Context) error }{h.NodeClaims}
	for _, r := range h.NodeClasses.Runnables() {
		stores = append(stores, r)
	}
	for _, store := range stores {
		go func() { _ = store.Start(ctx) }()
	}
	srcs.SetSynced()
	Eventually(func() bool { return h.NodeClaims.Synced() && h.NodeClasses.Synced() }, 10*time.Second).Should(BeTrue())
}
