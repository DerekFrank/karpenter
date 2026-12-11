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

package hydration_test

import (
	"context"
	"testing"

	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/node/hydration"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var hydrationController *hydration.Controller
var nodeState *clusternodeclaim.Store
var nodeStore clusternode.Reader
var env *test.Environment
var cloudProvider *fake.CloudProvider

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Lifecycle")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())

	cloudProvider = fake.NewCloudProvider()
})

var _ = BeforeEach(func() {
	cs := NewClusterState(ctx, env, cloudProvider)
	nodeState = cs.NodeClaims
	nodeStore = cs.Nodes.Reader
	hydrationController = hydration.NewController(env.Overlay, cloudProvider, nodeState, nodeStore)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})

var _ = Describe("Hydration", func() {
	DescribeTable(
		"Hydration",
		func(isNodeClaimManaged bool) {
			nodeClassRef := lo.Ternary(isNodeClaimManaged, &v1.NodeClassReference{
				Group: "karpenter.test.sh",
				Kind:  "TestNodeClass",
				Name:  "default",
			}, &v1.NodeClassReference{
				Group: "karpenter.test.sh",
				Kind:  "UnmanagedNodeClass",
				Name:  "default",
			})
			nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
				Spec: v1.NodeClaimSpec{
					NodeClassRef: nodeClassRef,
				},
			})
			delete(node.Labels, v1.NodeClassLabelKey(nodeClassRef.GroupKind()))
			ExpectApplied(ctx, env.Client, nodeClaim)
			node = nodeclaimutils.UpdateNodeOwnerReferences(nodeClaim, node)
			ExpectApplied(ctx, env.Client, node)
			ExpectReconcileSucceeded(ctx, hydrationController, client.ObjectKeyFromObject(nodeClaim))

			// The missing NodeClass label should have been propagated to the Node
			node = ExpectExists(ctx, env.Client, node)
			value, ok := node.Labels[v1.NodeClassLabelKey(nodeClassRef.GroupKind())]
			Expect(ok).To(Equal(isNodeClaimManaged))
			if isNodeClaimManaged {
				Expect(value).To(Equal(nodeClassRef.Name))
			}
		},
		Entry("should hydrate missing metadata onto the Node", true),
		Entry("should ignore Nodes which aren't managed by this Karpenter instance", false),
	)
	It("should patch a copy of the store's Node, leaving the store's own as it was", func() {
		nodeClaim, node := test.NodeClaimAndNode()
		delete(node.Labels, v1.NodeClassLabelKey(nodeClaim.Spec.NodeClassRef.GroupKind()))
		ExpectApplied(ctx, env.Client, nodeClaim)
		node = nodeclaimutils.UpdateNodeOwnerReferences(nodeClaim, node)
		ExpectApplied(ctx, env.Client, node)
		ExpectStoreObjectUnchangedBy(nodeStore, node.Name, func() {
			ExpectReconcileSucceeded(ctx, hydrationController, client.ObjectKeyFromObject(nodeClaim))
		})
		Expect(ExpectExists(ctx, env.Client, node).Labels).To(HaveKeyWithValue(v1.NodeClassLabelKey(nodeClaim.Spec.NodeClassRef.GroupKind()), nodeClaim.Spec.NodeClassRef.Name))
	})
})

var _ = Describe("Hydration Wakes", func() {
	var nodes *clusternodeclaim.Store
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	BeforeEach(func() {
		nodes = nodeState
		c := hydration.NewController(env.Overlay, cloudProvider, nodes, nodeStore)
		m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
			Scheme:     scheme.Scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Controller: config.Controller{SkipNameValidation: new(true)},
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(c.Register(ctx, m)).To(Succeed())
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(c.NodeClasses().Start(started, queue)).To(Succeed())
	})
	drain := func() []string {
		var names []string
		for queue.Len() > 0 {
			req, _ := queue.Get()
			names = append(names, req.Name)
			queue.Done(req)
		}
		return names
	}
	It("should wake for a NodeClaim once it's seen with the Node it registered, and not on the NodeClaim's updates", func() {
		nodeClaim, node := test.NodeClaimAndNode()
		// Apply the Node first without linking it to the NodeClaim, so neither the Node's change nor the DerivedField it
		// feeds reaches a NodeClaim entry, and the wake queue stays empty.
		ExpectApplied(ctx, env.Client, node)
		Consistently(drain).Should(BeEmpty(), "want nothing before the NodeClaim is seen")

		// The NodeClaim appears, and its entry transitions from absent to present, firing the wake.
		ExpectApplied(ctx, env.Client, nodeClaim)
		// Link the Node's ownerRef to the NodeClaim now that the NodeClaim has a UID, which updates the NodeClaim's
		// Derived.Linked.Node and fires another wake on the same key; the workqueue folds it.
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		node = ExpectExists(ctx, env.Client, node)
		node = nodeclaimutils.UpdateNodeOwnerReferences(nodeClaim, node)
		ExpectApplied(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}), "want the NodeClaim once it's seen with its Node")

		// Each step drains the queue until it's quiet first, so a late wake of the step before can't stand in for its own.
		ExpectQuiet(queue)
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)
		ExpectApplied(ctx, env.Client, nodeClaim)
		Consistently(drain).Should(BeEmpty(), "want nothing for the NodeClaim's status")

		ExpectDeleted(ctx, env.Client, nodeClaim)
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}), "want the NodeClaim once it's gone")
	})
})

var _ = Describe("Hydration Node Label Wakes", func() {
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	BeforeEach(func() {
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(hydrationController.NodeLabels().Start(started, queue)).To(Succeed())
	})
	drain := func() []string {
		var names []string
		for queue.Len() > 0 {
			req, _ := queue.Get()
			names = append(names, req.Name)
			queue.Done(req)
		}
		return names
	}
	It("should wake a NodeClaim when something else removes its Node's NodeClass label, and set the label again, and not on the Node's other changes", func() {
		nodeClaim, node := test.NodeClaimAndNode()
		key := v1.NodeClassLabelKey(nodeClaim.Spec.NodeClassRef.GroupKind())
		ExpectApplied(ctx, env.Client, nodeClaim)
		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		node = nodeclaimutils.UpdateNodeOwnerReferences(nodeClaim, node)
		ExpectApplied(ctx, env.Client, node)
		ExpectReconcileSucceeded(ctx, hydrationController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectExists(ctx, env.Client, node).Labels).To(HaveKeyWithValue(key, nodeClaim.Spec.NodeClassRef.Name))
		ExpectQuiet(queue)

		// A change of the Node that leaves its NodeClass label, such as another label, doesn't wake the NodeClaim.
		node = ExpectExists(ctx, env.Client, node)
		node.Labels["unrelated"] = "true"
		ExpectApplied(ctx, env.Client, node)
		Consistently(drain).Should(BeEmpty(), "want nothing for the Node's other labels")

		node = ExpectExists(ctx, env.Client, node)
		delete(node.Labels, key)
		ExpectApplied(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{nodeClaim.Name}), "want the NodeClaim once its Node's NodeClass label is removed")
		ExpectReconcileSucceeded(ctx, hydrationController, client.ObjectKeyFromObject(nodeClaim))
		Expect(ExpectExists(ctx, env.Client, node).Labels).To(HaveKeyWithValue(key, nodeClaim.Spec.NodeClassRef.Name))
	})
})
