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

package lifecycle_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Lifecycle Wakes", func() {
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	drain := func() []string {
		var names []string
		for queue.Len() > 0 {
			req, _ := queue.Get()
			names = append(names, req.Name)
			queue.Done(req)
		}
		return names
	}
	start := func(src source.SyncingSource) {
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(src.Start(started, queue)).To(Succeed())
	}
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClaim = test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
	})
	It("should wake a NodeClaim on a Node of its providerID, and register it from that Node in the reconcile the wake starts", func() {
		start(nodeClaimController.NodeChanges())
		ExpectQuiet(queue)

		node := test.Node(test.NodeOptions{ProviderID: nodeClaim.Status.ProviderID, Taints: []corev1.Taint{v1.UnregisteredNoExecuteTaint}})
		ExpectApplied(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeRegistered).IsTrue()).To(BeTrue())
		Expect(nodeClaim.Status.NodeName).To(Equal(node.Name))
	})
	It("should not wake a NodeClaim on a Node of another providerID", func() {
		start(nodeClaimController.NodeChanges())
		ExpectQuiet(queue)

		ExpectApplied(ctx, env.Client, test.Node(test.NodeOptions{ProviderID: test.RandomProviderID()}))
		Consistently(drain).Should(BeEmpty())
	})
	It("should wake a NodeClaim on a ResourceSlice local to its Node, and not on one local to another Node", func() {
		if env.Version.Minor() < 34 {
			Skip("DRA is only available in K8s versions >= 1.34.x")
		}
		DeferCleanup(func() { Expect(env.Client.DeleteAllOf(ctx, &resourcev1.ResourceSlice{})).To(Succeed()) })
		node := test.Node(test.NodeOptions{ProviderID: nodeClaim.Status.ProviderID})
		other := test.Node(test.NodeOptions{ProviderID: test.RandomProviderID()})
		ExpectApplied(ctx, env.Client, node, other)
		start(nodeClaimController.ResourceSliceChanges())
		ExpectQuiet(queue)

		ExpectApplied(ctx, env.Client, test.NodeLocalSlice(other, "other.example.com", "dev-0"))
		Consistently(drain).Should(BeEmpty())
		ExpectApplied(ctx, env.Client, test.NodeLocalSlice(node, "test.example.com", "dev-0"))
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
	})
	It("should wake a registered NodeClaim on its Node's deletion, and terminate its instance once the Node is gone", func() {
		node := test.Node(test.NodeOptions{ProviderID: nodeClaim.Status.ProviderID, Taints: []corev1.Taint{v1.UnregisteredNoExecuteTaint}})
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeRegistered).IsTrue()).To(BeTrue())

		// Finalizing the registered NodeClaim deletes its Node, which its finalizer holds, and waits for it to go.
		Expect(env.Client.Delete(ctx, nodeClaim)).To(Succeed())
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectExists(ctx, env.Client, node).DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeInstanceTerminating).IsTrue()).To(BeFalse())

		start(nodeClaimController.NodeClaimChanges())
		Eventually(drain).Should(ContainElement(nodeClaim.Name), "want the NodeClaim once its entry is seen")
		ExpectQuiet(queue)

		ExpectFinalizersRemoved(ctx, env.Client, node)
		ExpectNotFound(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeInstanceTerminating).IsTrue()).To(BeTrue())
	})
})
