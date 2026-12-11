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
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	nodeclaimdisruption "sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/disruption"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var nodeClaimDisruptionController *nodeclaimdisruption.Controller
var env *test.Environment
var cp *fake.CloudProvider
var cs karpentercluster.State
var it *cloudprovider.InstanceType

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Disruption")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cp = fake.NewCloudProvider()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = BeforeEach(func() {
	resources := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("100"),
		corev1.ResourceMemory: resource.MustParse("100Gi"),
	}
	it = fake.NewInstanceType(test.RandomName(),
		fake.WithArchitecture("arch"),
		fake.WithResources(resources),
		fake.WithOperatingSystems(string(corev1.Linux)),
		fake.WithOfferings(
			cloudprovider.Offering{
				Available:  true,
				Compatible: true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:  v1.CapacityTypeSpot,
					corev1.LabelTopologyZone: "test-zone-1a",
				}),
				Price: fake.PriceFromResources(resources),
			},
			cloudprovider.Offering{
				Available:  true,
				Compatible: true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
					corev1.LabelTopologyZone: "test-zone-1a",
				}),
				Price: fake.PriceFromResources(resources),
			},
		),
	)
	cp.SetInstanceTypes(append(cp.InstanceTypeList(), it))
	ctx = options.ToContext(ctx, test.Options())
	env.Clock.SetTime(time.Now())
	cs = NewClusterState(ctx, env, cp)
	// The NodeClass test.NodePool references, whose instance types the env-run instance type feed publishes.
	ExpectApplied(ctx, env.Client, test.DefaultNodeClass())
	nodeClaimDisruptionController = nodeclaimdisruption.NewController(env.Clock, env.Overlay, cp, cs.InstanceTypes, cs.NodeClaims, cs.NodePools, cs.NodeClasses)
})

var _ = AfterEach(func() {
	cp.Reset()
	ExpectCleanedUp(ctx, env.Client)
})

var _ = Describe("Disruption", func() {
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node

	BeforeEach(func() {
		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: it.Name,
				},
			},
		})
		// set the lastPodEvent to 5 minutes in the past
		nodeClaim.Status.LastPodEventTime.Time = env.Clock.Now().Add(-5 * time.Minute)
		ExpectApplied(ctx, env.Client, nodeClaim)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)
	})
	It("should set multiple disruption conditions simultaneously", func() {
		cp.Drifted = "drifted"
		nodePool.Spec.Disruption.ConsolidationPolicy = v1.ConsolidationPolicyWhenEmpty
		nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("30s")
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

		// step forward to make the node empty
		env.Clock.Step(60 * time.Second)
		ExpectReconcileSucceeded(ctx, nodeClaimDisruptionController, client.ObjectKeyFromObject(nodeClaim))

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()).To(BeTrue())
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()).To(BeTrue())
	})
	It("should patch a copy of the store's NodeClaim, leaving the store's own as it was", func() {
		cp.Drifted = "drifted"
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)
		ExpectStoreObjectUnchangedBy(cs.NodeClaims.Reader, nodeClaim.Name, func() {
			ExpectReconcileSucceeded(ctx, nodeClaimDisruptionController, client.ObjectKeyFromObject(nodeClaim))
		})
		Expect(ExpectExists(ctx, env.Client, nodeClaim).StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()).To(BeTrue())
	})
	It("should not set consolidatable condition for Static Nodepool", func() {
		nodePool = test.StaticNodePool()
		nodePool.Spec.Replicas = new(int64(1))
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: it.Name,
				},
			},
		})
		// set the lastPodEvent to 5 minutes in the past
		nodeClaim.Status.LastPodEventTime.Time = env.Clock.Now().Add(-5 * time.Minute)
		ExpectApplied(ctx, env.Client, nodeClaim)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

		cp.Drifted = "drifted"
		nodePool.Spec.Disruption.ConsolidationPolicy = v1.ConsolidationPolicyWhenEmpty
		nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("30s")
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

		// step forward to make the node empty
		env.Clock.Step(60 * time.Second)
		ExpectReconcileSucceeded(ctx, nodeClaimDisruptionController, client.ObjectKeyFromObject(nodeClaim))

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrifted).IsTrue()).To(BeTrue())
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()).To(BeFalse())
	})
	It("should remove multiple disruption conditions simultaneously", func() {
		nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("Never")

		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeConsolidatable)

		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)
		ExpectReconcileSucceeded(ctx, nodeClaimDisruptionController, client.ObjectKeyFromObject(nodeClaim))

		nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrifted)).To(BeNil())
		Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable)).To(BeNil())
	})
})

var _ = Describe("NodeClaim Disruption Wakes", func() {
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
		nodePool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			v1.NodePoolHashAnnotationKey:        "hash",
			v1.NodePoolHashVersionAnnotationKey: "v1",
		}}})
		nodeClaim, _ = test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
	})
	Context("NodePools", func() {
		BeforeEach(func() {
			ExpectApplied(ctx, env.Client, nodeClaim, nodePool)
			start(nodeClaimDisruptionController.NodePoolChanges())
			Eventually(drain).Should(Equal([]string{nodeClaim.Name}), "want the NodePool's NodeClaim once the NodePool is seen")
			ExpectQuiet(queue)
		})
		It("should not wake a NodePool's NodeClaims on its status updates", func() {
			nodePool.Status.Nodes = new(int64(3))
			nodePool.Status.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}
			nodePool.StatusConditions().SetTrue(v1.ConditionTypeNodeRegistrationHealthy)
			ExpectApplied(ctx, env.Client, nodePool)
			Consistently(drain).Should(BeEmpty())
		})
		It("should not wake a NodePool's NodeClaims on metadata updates that leave its hash", func() {
			nodePool.Labels = lo.Assign(nodePool.Labels, map[string]string{"test": "label"})
			ExpectApplied(ctx, env.Client, nodePool)
			Consistently(drain).Should(BeEmpty())
		})
		It("should wake a NodePool's NodeClaims on its spec updates", func() {
			nodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("5m")
			ExpectApplied(ctx, env.Client, nodePool)
			Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
		})
		DescribeTable("should wake a NodePool's NodeClaims on its hash annotation updates",
			func(key string) {
				nodePool.Annotations[key] = "changed"
				ExpectApplied(ctx, env.Client, nodePool)
				Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
			},
			Entry("hash", v1.NodePoolHashAnnotationKey),
			Entry("hash version", v1.NodePoolHashVersionAnnotationKey),
		)
		It("should wake a NodePool's NodeClaims once it's gone", func() {
			ExpectDeleted(ctx, env.Client, nodePool)
			Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
		})
	})
	Context("NodeClasses", func() {
		It("should wake the NodeClaims of a NodeClass on its status updates, and not those of another", func() {
			other, _ := test.NodeClaimAndNode(v1.NodeClaim{Spec: v1.NodeClaimSpec{NodeClassRef: &v1.NodeClassReference{
				Group: "karpenter.test.sh", Kind: "TestNodeClass", Name: "other"}}})
			ExpectApplied(ctx, env.Client, nodeClaim, other)
			nodeClass := ExpectExists(ctx, env.Client, test.DefaultNodeClass())
			for _, src := range nodeClaimDisruptionController.NodeClassChanges() {
				start(src)
			}
			Eventually(drain).Should(ConsistOf(nodeClaim.Name), "want the NodeClass's NodeClaim once the NodeClass is seen")
			ExpectQuiet(queue)

			nodeClass.StatusConditions().SetFalse(status.ConditionReady, "NotReady", "not ready")
			ExpectApplied(ctx, env.Client, nodeClass)
			Eventually(drain).Should(Equal([]string{nodeClaim.Name}))
		})
	})
})
