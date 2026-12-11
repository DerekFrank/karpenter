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

package readiness_test

import (
	"context"
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodepool/readiness"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	controller    *readiness.Controller
	ctx           context.Context
	env           *test.Environment
	cloudProvider *fake.CloudProvider
	nodePool      *v1.NodePool
	nodeClass     *v1alpha1.TestNodeClass
	cs            karpentercluster.State
)

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Counter")
}

var _ = BeforeSuite(func() {
	cloudProvider = fake.NewCloudProvider()
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
})
var _ = BeforeEach(func() {
	cs = NewClusterState(ctx, env, cloudProvider)
	controller = readiness.NewController(env.Clock, env.Overlay, cloudProvider, cs.NodePools, cs.NodeClasses)
})
var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("Readiness", func() {
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClass = test.NodeClass(v1alpha1.TestNodeClass{
			ObjectMeta: metav1.ObjectMeta{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name},
		})
		nodePool.Spec.Template.Spec.NodeClassRef.Group = object.GVK(nodeClass).Group
		nodePool.Spec.Template.Spec.NodeClassRef.Kind = object.GVK(nodeClass).Kind
	})
	It("should ignore NodePools which aren't managed by this instance of Karpenter", func() {
		nodePool.Spec.Template.Spec.NodeClassRef = &v1.NodeClassReference{
			Group: "karpenter.test.sh",
			Kind:  "UnmanagedNodeClass",
			Name:  "default",
		}
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(status.ConditionReady).IsUnknown()).To(BeFalse())
	})
	It("should patch a copy of the store's NodePool, leaving the store's own as it was", func() {
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectStoreObjectUnchangedBy(cs.NodePools.Reader, nodePool.Name, func() {
			ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		})
		Expect(ExpectExists(ctx, env.Client, nodePool).StatusConditions().Get(v1.ConditionTypeNodeClassReady).IsFalse()).To(BeTrue())
	})
	It("should have status condition on nodePool as not ready when nodeClass does not exist", func() {
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(status.ConditionReady).IsFalse()).To(BeTrue())
	})
	It("should have status condition on nodePool as ready if nodeClass is ready", func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		nodePool.StatusConditions().SetTrue(v1.ConditionTypeValidationSucceeded)
		Expect(nodePool.StatusConditions().IsTrue(status.ConditionReady)).To(BeTrue())
	})
	It("should have status condition on nodePool as not ready if nodeClass is not ready", func() {
		nodeClass.Status = v1alpha1.TestNodeClassStatus{
			Conditions: []status.Condition{
				{
					Type:               status.ConditionReady,
					Status:             metav1.ConditionFalse,
					Reason:             "reason",
					Message:            "message",
					LastTransitionTime: metav1.Time{Time: time.Now()},
				},
			},
		}
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().IsTrue(status.ConditionReady)).To(BeFalse())
	})
	It("should have status condition on nodePool as not ready if nodeClass does not have status conditions", func() {
		nodeClass.Status = v1alpha1.TestNodeClassStatus{
			Conditions: []status.Condition{},
		}
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().IsTrue(status.ConditionReady)).To(BeFalse())
	})
	It("should mark NodeClassReady status condition on nodePool as NotReady if nodeClass is terminating", func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		ExpectDeletionTimestampSet(ctx, env.Client, nodeClass)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(status.ConditionReady).IsFalse()).To(BeTrue())
	})
})

var _ = Describe("Readiness Wakes", func() {
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClass = test.NodeClass(v1alpha1.TestNodeClass{
			ObjectMeta: metav1.ObjectMeta{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name},
		})
		nodePool.Spec.Template.Spec.NodeClassRef.Group = object.GVK(nodeClass).Group
		nodePool.Spec.Template.Spec.NodeClassRef.Kind = object.GVK(nodeClass).Kind
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		for _, src := range controller.NodeClassChanges() {
			Expect(src.Start(started, queue)).To(Succeed())
		}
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
	It("should wake a NodePool when its NodeClass's readiness changes, and read the change on the wake", func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		Eventually(drain).Should(Equal([]string{nodePool.Name}))
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		Expect(ExpectExists(ctx, env.Client, nodePool).StatusConditions().IsTrue(v1.ConditionTypeNodeClassReady)).To(BeTrue())
		ExpectQuiet(queue)

		nodeClass.StatusConditions().SetFalse(status.ConditionReady, "NotReady", "not ready")
		ExpectApplied(ctx, env.Client, nodeClass)
		// The one reconcile the wake starts reads the NodeClass the wake saw, so it sets the NodePool's condition from it.
		Eventually(drain).Should(Equal([]string{nodePool.Name}))
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		Expect(ExpectExists(ctx, env.Client, nodePool).StatusConditions().Get(v1.ConditionTypeNodeClassReady).IsFalse()).To(BeTrue())
	})
	It("should wake a NodePool whose spec is edited, and stamp NodeClassReady at its new generation", func() {
		nodePoolChanges := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(nodePoolChanges.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(controller.NodePoolChanges().Start(started, nodePoolChanges)).To(Succeed())
		drainNodePools := func() []string {
			var names []string
			for nodePoolChanges.Len() > 0 {
				req, _ := nodePoolChanges.Get()
				names = append(names, req.Name)
				nodePoolChanges.Done(req)
			}
			return names
		}
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		// Settle the wakes of the create and of the controller's own patch before editing the spec.
		ExpectQuiet(nodePoolChanges)
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		generation := nodePool.Generation
		Expect(nodePool.StatusConditions().Get(v1.ConditionTypeNodeClassReady).ObservedGeneration).To(Equal(generation))

		// Editing the spec bumps the generation and changes nothing else the controller reads.
		nodePool.Spec.Template.Labels = map[string]string{"edited": "true"}
		ExpectApplied(ctx, env.Client, nodePool)
		Expect(ExpectExists(ctx, env.Client, nodePool).Generation).To(BeNumerically(">", generation))
		Eventually(drainNodePools).Should(Equal([]string{nodePool.Name}))
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(v1.ConditionTypeNodeClassReady).ObservedGeneration).To(Equal(nodePool.Generation))
		nodePool.StatusConditions().SetTrue(v1.ConditionTypeValidationSucceeded)
		Expect(nodePool.StatusConditions().IsTrue(status.ConditionReady)).To(BeTrue())
	})
	It("should not wake a NodePool for a NodeClass it doesn't name", func() {
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectQuiet(queue)
		other := test.NodeClass()
		ExpectApplied(ctx, env.Client, other)
		Consistently(drain).Should(BeEmpty())
	})
})
