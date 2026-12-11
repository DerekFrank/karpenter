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

package registrationhealth_test

import (
	"context"
	"testing"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/controllers/nodepool/registrationhealth"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	coreoptions "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	controller    *registrationhealth.Controller
	ctx           context.Context
	env           *test.Environment
	cloudProvider *fake.CloudProvider
	nodePool      *v1.NodePool
	nodeClass     *v1alpha1.TestNodeClass
	registrations *nodepool.Registrations
	nodePools     *nodepool.Store
	nodeClasses   *nodeclass.Stores
)

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "RegistrationHealth")
}

var _ = BeforeSuite(func() {
	ctx = coreoptions.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
})

var _ = BeforeEach(func() {
	cs := NewClusterState(ctx, env, cloudProvider)
	nodePools = cs.NodePools
	nodeClasses = cs.NodeClasses
	// The suite records launch outcomes itself, as the NodeClaim lifecycle controller does, so it claims them.
	registrations = nodepool.NewRegistrations(nodePools.Reader, nodepool.Fields.Registration.Holds(nodePools))
	controller = registrationhealth.NewController(env.Clock, env.Overlay, cloudProvider, nodePools, nodeClasses)
})
var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

// record records a launch outcome for the NodePool's current spec, as the NodeClaim lifecycle controller does.
func record(registered bool) {
	outcome := nodepool.RegistrationOutcome{Registered: registered}
	if !registered {
		outcome.Reason, outcome.Message = "InsufficientCapacity", "no capacity"
	}
	Expect(registrations.Record(nodePool, nodeClass.GetGeneration(), outcome)).To(Succeed())
}

// expectRecordUntouched expects nothing recorded for the NodePool, so the controller wrote no outcome.
func expectRecordUntouched() {
	GinkgoHelper()
	_, ok := nodePools.Get(nodePool.Name)
	Expect(ok).To(BeTrue())
	Expect(nodepool.RegistrationOf(nodePools.Reader, nodePool.Name)).To(BeZero(), "the controller recorded launch outcomes")
}

func expectCondition(want metav1.ConditionStatus) {
	GinkgoHelper()
	nodePool = ExpectExists(ctx, env.Client, nodePool)
	cond := nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)
	Expect(cond).ToNot(BeNil(), "NodeRegistrationHealthy is unset")
	Expect(cond.Status).To(Equal(want), "NodeRegistrationHealthy = %+v", cond)
}

var _ = Describe("RegistrationHealth", func() {
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClass = test.NodeClass(v1alpha1.TestNodeClass{
			ObjectMeta: metav1.ObjectMeta{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name},
		})
		nodePool.Spec.Template.Spec.NodeClassRef.Group = object.GVK(nodeClass).Group
		nodePool.Spec.Template.Spec.NodeClassRef.Kind = object.GVK(nodeClass).Kind
		_ = nodePool.StatusConditions().Clear(v1.ConditionTypeNodeRegistrationHealthy)
	})
	// apply applies the NodePool and its NodeClass; env.Client waits until the NodePool store has seen the NodePool.
	apply := func() {
		GinkgoHelper()
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		nodePool = ExpectExists(ctx, env.Client, nodePool)
	}
	It("should ignore setting NodeRegistrationHealthy status condition on NodePools which aren't managed by this instance of Karpenter", func() {
		nodePool.Spec.Template.Spec.NodeClassRef = &v1.NodeClassReference{
			Group: "karpenter.test.sh",
			Kind:  "UnmanagedNodeClass",
			Name:  "default",
		}
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)).To(BeNil())
	})
	It("should not set NodeRegistrationHealthy status condition on nodePool when nodeClass does not exist", func() {
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		Expect(nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)).To(BeNil())
	})
	It("should patch a copy of the store's NodePool, leaving the store's own as it was", func() {
		apply()
		ExpectStoreObjectUnchangedBy(nodePools.Reader, nodePool.Name, func() {
			ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		})
		expectCondition(metav1.ConditionUnknown)
	})
	It("should set NodeRegistrationHealthy status condition on a new nodePool as Unknown", func() {
		apply()
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionUnknown)
		Expect(nodePool.Status.NodeClassObservedGeneration).To(Equal(nodeClass.GetGeneration()))
		expectRecordUntouched()
	})
	It("should set NodeRegistrationHealthy status condition to True once a recorded NodeClaim registers", func() {
		apply()
		record(true)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionTrue)
	})
	It("should set NodeRegistrationHealthy status condition to False with the newest failure's reason once recorded failures reach the threshold", func() {
		nodePool.StatusConditions().SetTrue(v1.ConditionTypeNodeRegistrationHealthy)
		apply()
		record(true)
		record(false)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionTrue)

		Expect(registrations.Record(nodePool, nodeClass.GetGeneration(), nodepool.RegistrationOutcome{Reason: "RegistrationFailed", Message: "Failed to register node"})).To(Succeed())
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionFalse)
		cond := nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)
		Expect(cond.Reason).To(Equal("RegistrationFailed"))
		Expect(cond.Message).To(Equal("Failed to register node"))
	})
	It("should keep NodeRegistrationHealthy status condition False until registrations bring the failures under the threshold", func() {
		apply()
		record(false)
		record(false)
		record(true)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionFalse)

		record(true)
		record(true)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionTrue)
	})
	It("should set NodeRegistrationHealthy status condition on nodePool as Unknown, ignoring the recorded outcomes, if the nodeClass generation changes", func() {
		nodePool.StatusConditions().SetFalse(v1.ConditionTypeNodeRegistrationHealthy, "unhealthy", "unhealthy")
		nodePool.Status.NodeClassObservedGeneration = int64(1)
		apply()
		record(false)
		record(false)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionFalse)

		nodeClass.Spec.Tags = map[string]string{"keyTag-1": "valueTag-1"}
		ExpectApplied(ctx, env.Client, nodeClass)
		Expect(nodeClass.GetGeneration()).To(Equal(int64(2)))
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionUnknown)
		Expect(nodePool.Status.NodeClassObservedGeneration).To(Equal(int64(2)))

		// Outcomes recorded for the new NodeClass generation decide the condition.
		record(true)
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionTrue)
	})
	It("should set NodeRegistrationHealthy status condition on nodePool as Unknown, ignoring the recorded outcomes, if the nodePool is updated", func() {
		nodePool.StatusConditions().SetFalse(v1.ConditionTypeNodeRegistrationHealthy, "unhealthy", "unhealthy")
		nodePool.Status.NodeClassObservedGeneration = int64(1)
		apply()
		record(false)
		record(false)

		nodePool.Spec.Limits = map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("14")}
		apply()
		_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionUnknown)
		Expect(nodepool.RegistrationHealthOf(nodePools.Reader, nodePool, nodeClass.GetGeneration()).Status).To(Equal(nodepool.RegistrationUnknown))
	})
	// After a restart nothing is recorded, and a condition observed for the current spec stands.
	DescribeTable("should keep a persisted NodeRegistrationHealthy status condition when no outcomes are recorded",
		func(set func(*v1.NodePool), want metav1.ConditionStatus) {
			set(nodePool)
			nodePool.Status.NodeClassObservedGeneration = int64(1)
			apply()
			_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
			expectCondition(want)
			expectRecordUntouched()

			// A single failure doesn't decide the health, so the persisted condition still stands.
			record(false)
			_ = ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
			expectCondition(want)
		},
		Entry("True", func(np *v1.NodePool) { np.StatusConditions().SetTrue(v1.ConditionTypeNodeRegistrationHealthy) }, metav1.ConditionTrue),
		Entry("False", func(np *v1.NodePool) {
			np.StatusConditions().SetFalse(v1.ConditionTypeNodeRegistrationHealthy, "unhealthy", "unhealthy")
		}, metav1.ConditionFalse),
	)
	It("should drop the NodePool's launch outcomes once the NodePool is deleted", func() {
		apply()
		record(false)
		record(false)
		Expect(nodepool.RegistrationHealthOf(nodePools.Reader, nodePool, nodeClass.GetGeneration()).Status).To(Equal(nodepool.RegistrationUnhealthy))

		ExpectDeleted(ctx, env.Client, nodePool)
		Expect(nodepool.RegistrationHealthOf(nodePools.Reader, nodePool, nodeClass.GetGeneration()).Status).To(Equal(nodepool.RegistrationUnknown))
	})
	It("should drop the launch outcomes of a NodePool replaced by another of the same name", func() {
		apply()
		record(false)
		record(false)

		// Delete and re-create the NodePool under the same name; the API server gives it a new UID, so the recorded
		// outcomes, keyed by the original UID, no longer count for either the old or the replacement spec.
		ExpectDeleted(ctx, env.Client, nodePool)
		replacement := test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: nodePool.Name},
			Spec:       nodePool.Spec,
		})
		ExpectApplied(ctx, env.Client, replacement)
		replacement = ExpectExists(ctx, env.Client, replacement)
		Expect(nodepool.RegistrationHealthOf(nodePools.Reader, replacement, nodeClass.GetGeneration()).Status).To(Equal(nodepool.RegistrationUnknown))
		Expect(nodepool.RegistrationHealthOf(nodePools.Reader, nodePool, nodeClass.GetGeneration()).Status).To(Equal(nodepool.RegistrationUnknown))
	})
})

var _ = Describe("RegistrationHealth Wakes", func() {
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	BeforeEach(func() {
		c := registrationhealth.NewController(env.Clock, env.Overlay, cloudProvider, nodePools, nodeClasses)
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(c.Registrations().Start(started, queue)).To(Succeed())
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
	It("should wake for a NodePool when it appears, its spec or registration health changes, or it goes, and not on its status", func() {
		np := test.NodePool()
		ExpectApplied(ctx, env.Client, np)
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once it's seen")

		// Each step drains the queue until it's quiet first, so a late wake of the step before can't stand in for its own.
		ExpectQuiet(queue)
		Expect(registrations.Record(np, 1, nodepool.RegistrationOutcome{Registered: true})).To(Succeed())
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once an outcome makes it healthy")
		ExpectQuiet(queue)
		Expect(registrations.Record(np, 1, nodepool.RegistrationOutcome{Registered: true})).To(Succeed())
		Expect(registrations.Record(np, 1, nodepool.RegistrationOutcome{Reason: "Failed"})).To(Succeed())
		Consistently(drain).Should(BeEmpty(), "want nothing for outcomes that leave its health")
		Expect(registrations.Record(np, 1, nodepool.RegistrationOutcome{Reason: "Failed"})).To(Succeed())
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once an outcome makes it unhealthy")
		ExpectQuiet(queue)
		Expect(registrations.Record(np, 2, nodepool.RegistrationOutcome{Reason: "Failed"})).To(Succeed())
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once outcomes are recorded for a new spec")

		ExpectQuiet(queue)
		np.StatusConditions().SetTrue(v1.ConditionTypeNodeRegistrationHealthy)
		ExpectApplied(ctx, env.Client, np)
		Consistently(drain).Should(BeEmpty(), "want nothing for the NodePool's status")

		np.Spec.Limits = map[corev1.ResourceName]resource.Quantity{corev1.ResourceCPU: resource.MustParse("14")}
		ExpectApplied(ctx, env.Client, np)
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once its spec changes")

		ExpectQuiet(queue)
		ExpectDeleted(ctx, env.Client, np)
		Eventually(drain).Should(Equal([]string{np.Name}), "want the NodePool once it's gone")
	})
})

var _ = Describe("RegistrationHealth NodeClass Wakes", func() {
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
		for _, src := range controller.NodeClassSpecs() {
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
	It("should wake a NodePool when its NodeClass's spec changes, not on its status, and read the new generation on the wake", func() {
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		Eventually(drain).Should(Equal([]string{nodePool.Name}), "want the NodePool once its NodeClass is seen")
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		nodeClass = ExpectExists(ctx, env.Client, nodeClass)
		Expect(ExpectExists(ctx, env.Client, nodePool).Status.NodeClassObservedGeneration).To(Equal(nodeClass.Generation))
		ExpectQuiet(queue)

		nodeClass.StatusConditions().SetTrue(status.ConditionReady)
		ExpectApplied(ctx, env.Client, nodeClass)
		Consistently(drain).Should(BeEmpty(), "want nothing for the NodeClass's status")

		nodeClass.Spec.Tags = map[string]string{"key": "value"}
		ExpectApplied(ctx, env.Client, nodeClass)
		nodeClass = ExpectExists(ctx, env.Client, nodeClass)
		// The one reconcile the wake starts reads the NodeClass the wake saw.
		Eventually(drain).Should(Equal([]string{nodePool.Name}), "want the NodePool once its NodeClass's spec changes")
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		Expect(ExpectExists(ctx, env.Client, nodePool).Status.NodeClassObservedGeneration).To(Equal(nodeClass.Generation))
	})
})

var _ = Describe("RegistrationHealth Condition Wakes", func() {
	var queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClass = test.NodeClass(v1alpha1.TestNodeClass{
			ObjectMeta: metav1.ObjectMeta{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name},
		})
		nodePool.Spec.Template.Spec.NodeClassRef.Group = object.GVK(nodeClass).Group
		nodePool.Spec.Template.Spec.NodeClassRef.Kind = object.GVK(nodeClass).Kind
		_ = nodePool.StatusConditions().Clear(v1.ConditionTypeNodeRegistrationHealthy)
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(controller.Writes().Start(started, queue)).To(Succeed())
		ExpectApplied(ctx, env.Client, nodePool, nodeClass)
		nodePool = ExpectExists(ctx, env.Client, nodePool)
		record(true)
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
		expectCondition(metav1.ConditionTrue)
		ExpectQuiet(queue)
	})
	DescribeTable("should set NodeRegistrationHealthy again when something else changes it",
		func(edit func(*status.Condition)) {
			nodePool = ExpectExists(ctx, env.Client, nodePool)
			want := *nodePool.StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)
			for i := range nodePool.Status.Conditions {
				if nodePool.Status.Conditions[i].Type == v1.ConditionTypeNodeRegistrationHealthy {
					edit(&nodePool.Status.Conditions[i])
				}
			}
			Expect(env.Client.Status().Update(ctx, nodePool)).To(Succeed())
			// The edit alone wakes the NodePool, and the reconcile on the wake sets the condition from its outcomes again.
			Eventually(func() []string {
				var names []string
				for queue.Len() > 0 {
					req, _ := queue.Get()
					names = append(names, req.Name)
					queue.Done(req)
				}
				return names
			}).Should(Equal([]string{nodePool.Name}))
			ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(nodePool))
			got := ExpectExists(ctx, env.Client, nodePool).StatusConditions().Get(v1.ConditionTypeNodeRegistrationHealthy)
			Expect(got.Status).To(Equal(want.Status))
			Expect(got.Reason).To(Equal(want.Reason))
			Expect(got.ObservedGeneration).To(Equal(want.ObservedGeneration))
		},
		Entry("its status", func(c *status.Condition) {
			c.Status, c.Reason, c.Message = metav1.ConditionFalse, "Tampered", "tampered"
		}),
		Entry("only its observedGeneration", func(c *status.Condition) { c.ObservedGeneration-- }),
	)
})
