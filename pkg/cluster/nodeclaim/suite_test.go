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
	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/offering"
	"sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/cluster/volumeattachment"
)

func TestNodeClaim(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "NodeClaim")
}

// harness is the NodeClaim store with what its instance type Derivers read, the NodeClasses and the instance types,
// built over statetest.Objects as cluster.New builds them, for the specs of the NodeClaim's own Derivers.
type harness struct {
	NodeClasses *nodeclass.Stores
	NodeClaims  *Store
	// offerings is the offering source the instance type stores follow, which resolves the instance types publish
	// sets.
	offerings *offering.Source
	resolved  *cloudprovider.InstanceTypes
	// nodes and pods are the stores the NodeClaims' Derivers read, which start starts with them.
	nodes      *node.Store
	pods       *pod.Store
	csiNodes   *node.CSINodeStore
	daemonSets *daemonset.Store
	vas        *volumeattachment.Store
}

// newHarness builds the stores over sources that haven't synced.
func newHarness(ctx context.Context, cloudProvider cloudprovider.CloudProvider) (harness, *statetest.Objects) {
	srcs := statetest.NewUnsyncedObjects()
	clk := clock.RealClock{}
	kinds := cloudProvider.GetSupportedNodeClasses()
	managed := lo.Map(kinds, func(nodeClass status.Object, _ int) schema.GroupKind { return object.GVK(nodeClass).GroupKind() })
	g := state.NewGate()
	nodeClasses := nodeclass.New(g, clk, srcs.Source, kinds)
	resolved := &cloudprovider.InstanceTypes{}
	offerings := offering.NewSource(func(_ context.Context, nodeClass client.Object) (cloudprovider.InstanceTypes, int64, error) {
		return *resolved, nodeClass.GetGeneration(), nil
	})
	instanceTypes := instancetype.New(ctx, g, offerings, nodeClasses, state.NewStore[instancetype.Key, instancetype.CapacityOverlays, instancetype.CapacityAdjustmentDerived, struct{}]().Reader,
		state.NewStore[instancetype.OfferingKey, instancetype.PriceOverlays, instancetype.PriceAdjustmentDerived, struct{}]().Reader,
		state.NewStore[v1.NodeClassReference, instancetype.Evaluation, instancetype.EvaluationDerived, struct{}]().Reader)
	pods, _ := pod.New(g, clk, srcs.Source(&corev1.Pod{}), pvc.New(g).Reader)
	csiNodes := node.NewCSINodes(g, srcs.Source(&storagev1.CSINode{}))
	daemonSets := daemonset.New(g, srcs.Source(&appsv1.DaemonSet{}), pods.Reader)
	vas := volumeattachment.New(g, srcs.Source(&storagev1.VolumeAttachment{}))
	nodes := node.New(ctx, g, srcs.Source(&corev1.Node{}), pods.Reader, csiNodes.Reader, daemonSets.Reader, vas.Reader, nil)
	nodeClaims, _ := New(ctx, g, clk, srcs.Source(&v1.NodeClaim{}), managed, nodes.Reader, instanceTypes)
	ginkgo.DeferCleanup(func() {
		nodeClaims.Close()
		nodes.Close()
		vas.Close()
		pods.Close()
		instanceTypes.InstanceTypes.Close()
		instanceTypes.Offerings.Close()
		instanceTypes.Statuses.Close()
		for _, k := range nodeClasses.Kinds() {
			k.Store.Close()
		}
	})
	// The spec publishes through the offering source, as a provider's does, which the stores follow.
	return harness{NodeClasses: nodeClasses, offerings: offerings, resolved: resolved,
		NodeClaims: nodeClaims, nodes: nodes, pods: pods, csiNodes: csiNodes, daemonSets: daemonSets, vas: vas}, srcs
}

// publish makes its the instance types of the NodeClass ref names, which the offering source resolves from its entry,
// and returns once the stores hold them.
func (h harness) publish(ref v1.NodeClassReference, its cloudprovider.InstanceTypes) {
	ginkgo.GinkgoHelper()
	e, ok := nodeclass.Get(h.NodeClasses, ref)
	Expect(ok).To(BeTrue())
	*h.resolved = its
	Expect(h.offerings.Observe(context.Background(), ref, e.Object)).To(Succeed())
}

// start starts the object stores, as State.RegisterHydrators does under the manager, marks srcs synced, and returns once they
// are.
func (h harness) start(ctx context.Context, srcs *statetest.Objects) {
	ginkgo.GinkgoHelper()
	stores := []interface{ Start(context.Context) error }{h.NodeClaims, h.nodes, h.pods, h.csiNodes, h.daemonSets, h.vas}
	for _, k := range h.NodeClasses.Kinds() {
		stores = append(stores, k.Store)
	}
	for _, store := range stores {
		go func() { _ = store.Start(ctx) }()
	}
	srcs.SetSynced()
	Eventually(func() bool {
		return h.NodeClaims.Synced() && lo.EveryBy(h.NodeClasses.Kinds(), func(k nodeclass.Kind) bool { return k.Store.Synced() })
	}, 10*time.Second).Should(BeTrue())
}
