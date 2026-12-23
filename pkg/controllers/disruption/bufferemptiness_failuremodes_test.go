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

package disruption_test

import (
	"context"
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// These specs pin down review questions on #3732. Each "FAILURE MODE" spec asserts the behavior the question
// suspects, so it passing means the failure mode is real. The "control" specs show the same setup without the
// confounding factor, so the difference is attributable to it.
var _ = Describe("BufferEmptiness failure modes", func() {
	var nodePool *v1.NodePool
	var bufferCtx context.Context
	var controller *disruption.Controller

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
			ConsolidateAfter:    v1.MustParseNillableDuration("0s"),
			ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized,
			Budgets:             []v1.Budget{{Nodes: "100%"}},
		}}})
		bufferCtx = capacityBufferContext()
		c := disruption.MakeConsolidation(env.Clock, cluster, env.Client, prov, cloudProvider, recorder, queue)
		// Use the PR's real validator (minus the wait), so these show validation doesn't catch the cases either
		validator := validateWithoutWait{before: func() {}, validator: disruption.NewBufferEmptinessValidator(c)}
		controller = disruption.NewController(bufferCtx, env.Clock, env.Client, prov, cloudProvider, recorder, cluster, queue, clusterCost,
			disruption.WithMethods(disruption.NewBufferEmptiness(c, disruption.WithValidator(validator))))
	})
	// ExpectCleanedUp doesn't delete CapacityBuffers or PodTemplates, so a buffer would leak into later specs
	AfterEach(func() {
		Expect(env.Client.DeleteAllOf(ctx, &autoscalingv1beta1.CapacityBuffer{}, client.InNamespace("default"))).To(Succeed())
		Expect(env.Client.DeleteAllOf(ctx, &corev1.PodTemplate{}, client.InNamespace("default"))).To(Succeed())
	})
	expectDeleted := func(node *corev1.Node) {
		GinkgoHelper()
		cmds := queue.GetCommands()
		Expect(cmds).To(HaveLen(1))
		Expect(cmds[0].Decision()).To(Equal(disruption.DeleteDecision))
		Expect(cmds[0].SourceNodeNames()).To(ConsistOf(node.Name))
	}
	doesntFitEvent := func(node *corev1.Node) bool {
		return recorder.DetectedEvent(fmt.Sprintf("Node %q has buffer pods that don't fit on other nodes", node.Name))
	}

	// Q1: the candidate's own buffer pods fit nowhere. Virtual pods are provisionable, so their PodErrors are
	// dropped by AllNonPendingPodsScheduled, and no NewNodeClaims get created, so the check reads as "fits elsewhere".
	Context("Q1: the candidate's own buffer has nowhere to go", func() {
		var medium *cloudprovider.InstanceType
		var nodeClaim *v1.NodeClaim
		var node *corev1.Node
		// applyOnlyBufferNode puts a buffer of two 3 CPU pods on the only node in the cluster
		applyOnlyBufferNode := func() {
			GinkgoHelper()
			nodeClaim, node = consolidatableNodeClaimAndNode(nodePool, medium)
			applyBufferNodes(bufferCtx, append(capacityBuffer("buffer", "3", 2), nodePool, nodeClaim, node), nil, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			cluster.UpdateBufferPodCounts(map[string]int{node.Spec.ProviderID: 2})
		}
		BeforeEach(func() {
			medium = onDemandInstanceType("medium", "8", 0.318)
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{medium}
		})

		It("control: keeps the only buffer node when a replacement could launch", func() {
			applyOnlyBufferNode()

			ExpectSingletonReconciled(bufferCtx, controller)

			Expect(queue.GetCommands()).To(BeEmpty())
			Expect(doesntFitEvent(node)).To(BeTrue())
		})
		It("FAILURE MODE: deletes the only buffer node when no offering is available (ICE)", func() {
			applyOnlyBufferNode()
			// The instance type is still known, so the candidate prices normally, but nothing can launch
			medium.Offerings[0].Available = false

			ExpectSingletonReconciled(bufferCtx, controller)

			expectDeleted(node)
		})
		It("NOT a failure mode: keeps the only buffer node when the NodePool is at its limit", func() {
			nodePool.Spec.Limits = v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")})
			applyOnlyBufferNode()

			ExpectSingletonReconciled(bufferCtx, controller)

			// The simulation credits the candidate's capacity back to the limit, so it plans a replacement NodeClaim
			Expect(queue.GetCommands()).To(BeEmpty())
			Expect(doesntFitEvent(node)).To(BeTrue())
		})
	})

	// Q2: any new NodeClaim in the simulation blocks the delete, including ones for pods unrelated to the candidate.
	Context("Q2: unrelated new NodeClaims block the delete", func() {
		var large, small *cloudprovider.InstanceType
		var largeNodeClaim, smallNodeClaim *v1.NodeClaim
		var largeNode, smallNode *corev1.Node
		// applySplitBuffer is the PR's own split-buffer setup: four 1800m pods the large node can hold alone, split 2/2
		applySplitBuffer := func(objects ...client.Object) {
			GinkgoHelper()
			objects = append(capacityBuffer("buffer", "1800m", 4), append(objects, nodePool, largeNodeClaim, largeNode, smallNodeClaim, smallNode)...)
			applyBufferNodes(bufferCtx, objects, nil, []*corev1.Node{largeNode, smallNode}, []*v1.NodeClaim{largeNodeClaim, smallNodeClaim})
			cluster.UpdateBufferPodCounts(map[string]int{largeNode.Spec.ProviderID: 2, smallNode.Spec.ProviderID: 2})
		}
		BeforeEach(func() {
			large, small = onDemandInstanceType("large", "8", 0.318), onDemandInstanceType("small", "4", 0.179)
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, small}
			largeNodeClaim, largeNode = consolidatableNodeClaimAndNode(nodePool, large)
			smallNodeClaim, smallNode = consolidatableNodeClaimAndNode(nodePool, small)
		})

		It("control: deletes the small node when nothing else needs capacity", func() {
			applySplitBuffer()

			ExpectSingletonReconciled(bufferCtx, controller)

			expectDeleted(smallNode)
		})
		It("FAILURE MODE: an unrelated pending pod that needs a new node blocks the delete, with a misleading event", func() {
			// 6 CPU fits a new large node but neither existing node, with or without the small node
			pending := test.UnschedulablePod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")},
			}})
			applySplitBuffer(pending)

			ExpectSingletonReconciled(bufferCtx, controller)

			Expect(queue.GetCommands()).To(BeEmpty())
			// The small node's buffer does fit on the large node; the event blames it anyway
			Expect(doesntFitEvent(smallNode)).To(BeTrue())
		})
		It("FAILURE MODE: another buffer that still needs a new node blocks the delete", func() {
			applySplitBuffer(capacityBuffer("other", "6", 1)...)

			ExpectSingletonReconciled(bufferCtx, controller)

			Expect(queue.GetCommands()).To(BeEmpty())
			Expect(doesntFitEvent(smallNode)).To(BeTrue())
		})
	})

	// Q3: virtual pods that land on an uninitialized node get an UninitializedNodeError, which is dropped like any
	// other provisionable pod's error, so the buffer counts as fitting on capacity that may never come up.
	Context("Q3: buffer counts as fitting on an uninitialized node", func() {
		var large, small *cloudprovider.InstanceType
		var uninitNodeClaim, smallNodeClaim *v1.NodeClaim
		var uninitNode, smallNode *corev1.Node
		BeforeEach(func() {
			large, small = onDemandInstanceType("large", "8", 0.318), onDemandInstanceType("small", "4", 0.179)
			cloudProvider.InstanceTypes = []*cloudprovider.InstanceType{large, small}
			uninitNodeClaim, uninitNode = consolidatableNodeClaimAndNode(nodePool, large)
			smallNodeClaim, smallNode = consolidatableNodeClaimAndNode(nodePool, small)
		})
		applyNodes := func(initializeLarge bool) {
			GinkgoHelper()
			ExpectApplied(bufferCtx, env.Client, append(capacityBuffer("buffer", "1800m", 2), nodePool, uninitNodeClaim, uninitNode, smallNodeClaim, smallNode)...)
			initialized := []*corev1.Node{smallNode}
			initializedClaims := []*v1.NodeClaim{smallNodeClaim}
			if initializeLarge {
				initialized, initializedClaims = append(initialized, uninitNode), append(initializedClaims, uninitNodeClaim)
			} else {
				// Inform cluster state about the large node but leave it uninitialized, like an in-flight refill node
				ExpectReconcileSucceeded(bufferCtx, nodeStateController, client.ObjectKeyFromObject(uninitNode))
				ExpectReconcileSucceeded(bufferCtx, nodeClaimStateController, client.ObjectKeyFromObject(uninitNodeClaim))
			}
			ExpectMakeNodesAndNodeClaimsInitializedAndStateUpdated(bufferCtx, env.Client, env.Clock, nodeStateController, nodeClaimStateController, initialized, initializedClaims)
			cluster.UpdateBufferPodCounts(map[string]int{smallNode.Spec.ProviderID: 2})
			stateNode, ok := lo.Find(slices.Collect(cluster.Nodes()), func(n *state.StateNode) bool { return n.NodeClaim != nil && n.NodeClaim.Name == uninitNodeClaim.Name })
			Expect(ok).To(BeTrue())
			Expect(stateNode.Initialized()).To(Equal(initializeLarge))
		}

		It("control: deletes the small node when its buffer fits on an initialized node", func() {
			applyNodes(true)

			ExpectSingletonReconciled(bufferCtx, controller)

			expectDeleted(smallNode)
		})
		It("FAILURE MODE: deletes the small node when its buffer only fits on an uninitialized node", func() {
			applyNodes(false)

			ExpectSingletonReconciled(bufferCtx, controller)

			// Real pods would get "would schedule against uninitialized nodeclaim" and the node would be kept
			expectDeleted(smallNode)
		})
	})
})
