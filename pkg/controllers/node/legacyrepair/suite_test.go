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

package legacyrepair_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/object"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/node/legacyrepair"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/utils/pretty"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var healthController *legacyrepair.Controller
var env *test.Environment
var cloudProvider *fake.CloudProvider
var recorder *test.EventRecorder
var cs karpentercluster.State

// register registers c on a manager that never starts, which derives the node health counts as the operator does.
func register(c *legacyrepair.Controller) {
	GinkgoHelper()
	m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	Expect(err).ToNot(HaveOccurred())
	Expect(c.Register(ctx, m)).To(Succeed())
}

// expectApplied applies the objects; env.Client waits for cluster state's Node and NodeClaim stores to see each write.
func expectApplied(objects ...client.Object) {
	GinkgoHelper()
	ExpectApplied(ctx, env.Client, objects...)
}

// managedNodeClaim is a NodeClaim whose Node cluster state holds once it's applied, since the Node has an instance type.
func managedNodeClaim() v1.NodeClaim {
	return v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{
		Finalizers: []string{v1.TerminationFinalizer},
		Labels:     map[string]string{corev1.LabelInstanceTypeStable: "default-instance-type"},
	}}
}

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "LegacyRepair")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(
		test.WithCRDs(apis.CRDs...),
		test.WithCRDs(v1alpha1.CRDs...),
		test.WithFieldIndexers(test.VolumeAttachmentFieldIndexer(ctx), test.NodeProviderIDFieldIndexer(ctx)),
	)
	// The legacy controller runs only with the NodeRepair feature gate and --legacy-node-repair, under which cluster state
	// counts the node health it guards repair with.
	ctx = options.ToContext(ctx, test.Options(test.OptionsFields{LegacyNodeRepair: new(true), FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
	cloudProvider = fake.NewCloudProvider()
	recorder = test.NewEventRecorder()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("Node Health", func() {
	var node *corev1.Node
	var nodeClaim *v1.NodeClaim
	var nodePool *v1.NodePool

	BeforeEach(func() {
		env.Clock.SetTime(time.Now())
		cloudProvider.Reset()
		cs = NewClusterState(ctx, env, cloudProvider)
		healthController = legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
		register(healthController)

		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(managedNodeClaim())
		node.Labels[v1.NodePoolLabelKey] = nodePool.Name
		nodeClaim.Labels[v1.NodePoolLabelKey] = nodePool.Name
		cloudProvider.CreatedNodeClaims[node.Spec.ProviderID] = nodeClaim
	})

	AfterEach(func() {
		ExpectCleanedUp(ctx, env.Client)

		// Reset the metrics collectors
		metrics.NodeClaimsDisruptedTotal.Reset()
		disruption.NodeClaimsUnhealthyDisruptedTotal.Reset()
	})

	Context("Reconciliation", func() {
		It("should delete nodes that are unhealthy by the cloud provider", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())
		})
		It("should delete nodes that registered unhealthy before the NodeClass label was synced", func() {
			nodeClassLabelKey := v1.NodeClassLabelKey(nodeClaim.Spec.NodeClassRef.GroupKind())
			nodeClassName := node.Labels[nodeClassLabelKey]
			delete(node.Labels, nodeClassLabelKey)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			expectApplied(nodePool, nodeClaim, node)

			// Sync the NodeClass label onto the Node without changing its conditions
			node = ExpectExists(ctx, env.Client, node)
			conditions := node.Status.Conditions
			node.Labels[nodeClassLabelKey] = nodeClassName
			expectApplied(node)
			node = ExpectExists(ctx, env.Client, node)
			Expect(node.Status.Conditions).To(Equal(conditions))

			env.Clock.Step(60 * time.Minute)
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())
		})
		It("should not delete a NodeClaim for another provider's unhealthy Node", func() {
			// The Node is another provider's: its node class isn't one this cloud provider supports. Its own NodeClaim is
			// that provider's, and a managed NodeClaim carries the same providerID.
			delete(node.Labels, v1.NodeClassLabelKey(nodeClaim.Spec.NodeClassRef.GroupKind()))
			node.Labels["karpenter.test.sh/unmanagednodeclass"] = "default"
			node.OwnerReferences = nil
			foreign := nodeClaim.DeepCopy()
			foreign.Name = fmt.Sprintf("%s-foreign", nodeClaim.Name)
			foreign.Spec.NodeClassRef = &v1.NodeClassReference{Group: "karpenter.test.sh", Kind: "UnmanagedNodeClass", Name: "default"}
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, foreign, node)
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			for _, claim := range []*v1.NodeClaim{nodeClaim, foreign} {
				claim = ExpectExists(ctx, env.Client, claim)
				Expect(claim.DeletionTimestamp).To(BeNil())
			}
		})
		It("should not delete node when unhealthy type does not match cloud provider passed in value", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "FakeHealthyNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should not delete node when health status does not match cloud provider passed in value", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should not delete node when health duration is not reached", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(20 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should set annotation termination grace period when force termination is started", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Format(time.RFC3339)))
		})
		It("should not respect termination grace period if set on the nodepool", func() {
			nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{v1.NodeClaimTerminationTimestampAnnotationKey: env.Clock.Now().Add(120 * time.Minute).Format(time.RFC3339)})
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, env.Clock.Now().Format(time.RFC3339)))
		})
		It("should not update termination grace period if set before the current time", func() {
			terminationTime := env.Clock.Now().Add(-3 * time.Minute).Format(time.RFC3339)
			nodeClaim.Annotations = lo.Assign(nodeClaim.Annotations, map[string]string{v1.NodeClaimTerminationTimestampAnnotationKey: terminationTime})
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.NodeClaimTerminationTimestampAnnotationKey, terminationTime))
		})
		It("should return the requeue interval for the condition closest to its terminationDuration", func() {
			cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
				{
					ConditionType:      "BadNode",
					ConditionStatus:    corev1.ConditionFalse,
					TolerationDuration: 60 * time.Minute,
					Action:             cloudprovider.ReplaceNode,
				},
				{
					ConditionType:      "ValidUnhealthyCondition",
					ConditionStatus:    corev1.ConditionFalse,
					TolerationDuration: 30 * time.Minute,
					Action:             cloudprovider.ReplaceNode,
				},
			}
			// The controller is rebuilt over the policies as they are now, on a fresh State: a State derives node health once.
			cs = NewClusterState(ctx, env, cloudProvider)
			healthController = legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
			register(healthController)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "ValidUnhealthyCondition",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			}, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			})
			expectApplied(nodePool, nodeClaim, node)

			env.Clock.Step(27 * time.Minute)

			result := ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(result.RequeueAfter).To(BeNumerically("~", time.Minute*3, time.Second))
		})
		It("should return the requeue interval for the time between now and when the nodeClaim termination time", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:   "BadNode",
				Status: corev1.ConditionFalse,
				// We expect the last transition for HealthyNode condition to wait 30 minutes
				LastTransitionTime: metav1.Time{Time: time.Now()},
			})
			expectApplied(nodePool, nodeClaim, node)

			env.Clock.Step(27 * time.Minute)

			result := ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(result.RequeueAfter).To(BeNumerically("~", time.Minute*3, time.Second))
		})
	})

	Context("Repair policies", func() {
		It("should ignore policies with a non-replace action", func() {
			cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.RebootNode,
			}}
			// The controller is rebuilt over the policies as they are now, on a fresh State: a State derives node health once.
			cs = NewClusterState(ctx, env, cloudProvider)
			healthController = legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
			register(healthController)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)

			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should replace with the replace policy when a reboot policy also matches", func() {
			cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
				{
					ConditionType:      "BadNode",
					ConditionStatus:    corev1.ConditionFalse,
					ReasonRegex:        "Transient",
					TolerationDuration: 10 * time.Minute,
					Action:             cloudprovider.RebootNode,
				},
				{
					ConditionType:      "BadNode",
					ConditionStatus:    corev1.ConditionFalse,
					TolerationDuration: 30 * time.Minute,
					Action:             cloudprovider.ReplaceNode,
				},
			}
			// The controller is rebuilt over the policies as they are now, on a fresh State: a State derives node health once.
			cs = NewClusterState(ctx, env, cloudProvider)
			healthController = legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
			register(healthController)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				Reason:             "Transient",
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			expectApplied(nodePool, nodeClaim, node)

			// The reboot policy's 10m toleration doesn't apply; the replace policy waits its own 30m.
			env.Clock.Step(15 * time.Minute)
			result := ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(result.RequeueAfter).To(BeNumerically("~", 15*time.Minute, time.Second))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp).To(BeNil())

			env.Clock.Step(15 * time.Minute)
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp).ToNot(BeNil())
		})
		It("should only match a policy with a reason regex when the condition reason matches", func() {
			cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{{
				ConditionType:      "BadNode",
				ConditionStatus:    corev1.ConditionFalse,
				ReasonRegex:        "^Fatal$",
				TolerationDuration: 30 * time.Minute,
				Action:             cloudprovider.ReplaceNode,
			}}
			// The controller is rebuilt over the policies as they are now, on a fresh State: a State derives node health once.
			cs = NewClusterState(ctx, env, cloudProvider)
			healthController = legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
			register(healthController)
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				Reason:             "Other",
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)

			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp).To(BeNil())

			node.Status.Conditions[len(node.Status.Conditions)-1].Reason = "Fatal"
			expectApplied(node)
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp).ToNot(BeNil())
		})
	})

	Context("Forceful termination", func() {
		It("should ignore node disruption budgets", func() {
			// Blocking disruption budgets
			nodePool.Spec.Disruption = v1.Disruption{
				Budgets: []v1.Budget{
					{
						Nodes: "0",
					},
				},
			}
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())
		})
		It("should ignore do-not-disrupt on a node", func() {
			node.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())
		})
		It("should ignore unhealthy nodes if more then 20% of the nodes are unhealthy in a nodepool", func() {
			expectApplied(nodePool)
			nodeClaims, nodes := test.NodeClaimsAndNodes(10, managedNodeClaim())
			for i := range 3 {
				nodes[i].Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
					Type:               "BadNode",
					Status:             corev1.ConditionFalse,
					LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
				})
			}
			for i := range nodes {
				nodes[i].Labels[v1.NodePoolLabelKey] = nodePool.Name
				nodeClaims[i].Labels[v1.NodePoolLabelKey] = nodePool.Name
			}
			for i := range 10 {
				expectApplied(nodeClaims[i], nodes[i])
			}
			env.Clock.Step(60 * time.Minute)

			// Determine if we should delete unhealthy nodes
			nodeOne := nodes[0]
			nodeClaimOne := nodeClaims[0]
			result := ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodeOne))
			Expect(result.RequeueAfter).To(BeZero())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaimOne)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())

			nodeTwo := nodes[1]
			nodeClaimTwo := nodeClaims[1]
			result = ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodeTwo))
			Expect(result.RequeueAfter).To(BeZero())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaimTwo)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should ignore unhealthy nodes if more then 20% of the nodes are unhealthy in a cluster", func() {
			nodeClaims, nodes := test.NodeClaimsAndNodes(10, managedNodeClaim())
			for i := range 3 {
				nodes[i].Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
					Type:               "BadNode",
					Status:             corev1.ConditionFalse,
					LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
				})
			}
			for i := range 10 {
				expectApplied(nodeClaims[i], nodes[i])
			}

			env.Clock.Step(60 * time.Minute)

			// Determine if we should delete unhealthy nodes
			nodeOne := nodes[0]
			nodeClaimOne := nodeClaims[0]
			result := ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodeOne))
			Expect(result.RequeueAfter).To(BeZero())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaimOne)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())

			nodeTwo := nodes[1]
			nodeClaimTwo := nodeClaims[1]
			result = ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodeTwo))
			Expect(result.RequeueAfter).To(BeZero())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaimTwo)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())

			nodeThree := nodes[2]
			nodeClaimThree := nodeClaims[2]
			result = ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodeThree))
			Expect(result.RequeueAfter).To(BeZero())
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaimThree)
			Expect(nodeClaim.DeletionTimestamp).To(BeNil())
		})
		It("should consider round up when there is a low number of nodes for a nodepool", func() {
			nodeClaims := []*v1.NodeClaim{}
			nodes := []*corev1.Node{}
			for i := range 3 {
				nodeClaim, node = test.NodeClaimAndNode(managedNodeClaim())
				if i == 0 {
					node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
						Type:               "BadNode",
						Status:             corev1.ConditionFalse,
						LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
					})
				}
				node.Labels[v1.NodePoolLabelKey] = nodePool.Name
				nodeClaim.Labels[v1.NodePoolLabelKey] = nodePool.Name
				nodeClaims = append(nodeClaims, nodeClaim)
				nodes = append(nodes, node)
				expectApplied(nodePool, nodeClaim, node)
			}

			env.Clock.Step(60 * time.Minute)
			// Determine to delete unhealthy nodes
			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(nodes[0]))
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaims[0])
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())
		})
	})
	Context("Metrics", func() {
		It("should fire a karpenter_nodeclaims_disrupted_total metric when unhealthy", func() {
			node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
				Type:               "BadNode",
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.Time{Time: env.Clock.Now()},
			})
			env.Clock.Step(60 * time.Minute)
			expectApplied(nodePool, nodeClaim, node)

			ExpectReconcileSucceeded(ctx, healthController, client.ObjectKeyFromObject(node))
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.DeletionTimestamp).ToNot(BeNil())

			ExpectMetricCounterValue(metrics.NodeClaimsDisruptedTotal, 1, map[string]string{
				metrics.ReasonLabel:              metrics.UnhealthyReason,
				metrics.NodePoolLabel:            nodePool.Name,
				metrics.ConsolidationPolicyLabel: "",
				metrics.TerminationModeLabel:     metrics.TerminationModeGraceful,
			})
			ExpectMetricCounterValue(disruption.NodeClaimsUnhealthyDisruptedTotal, 1, map[string]string{
				disruption.RepairCondition.Name: pretty.ToSnakeCase(string(cloudProvider.RepairPolicies()[0].ConditionType)),
				metrics.NodePoolLabel:           nodePool.Name,
				metrics.TerminationModeLabel:    metrics.TerminationModeGraceful,
			})
		})
	})
})

var _ = Describe("LegacyRepair Wakes", func() {
	var wakes workqueue.TypedRateLimitingInterface[reconcile.Request]
	// start builds the controller over the cloud provider's policies as they are, and starts its conditions source.
	start := func() {
		cs = NewClusterState(ctx, env, cloudProvider)
		c := legacyrepair.NewController(env.Overlay, cloudProvider, cs.Nodes, cs.NodeClaims, cs.Pods.Reader, cs.NodePools.Reader, cs.Cluster.Reader, cs.NodePoolsUnhealthy, cs.ClusterUnhealthy, env.Clock, recorder)
		register(c)
		wakes = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(wakes.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(c.Conditions().Start(started, wakes)).To(Succeed())
	}
	BeforeEach(func() { cloudProvider.Reset() })
	AfterEach(func() { ExpectCleanedUp(ctx, env.Client) })
	drain := func() []string {
		var names []string
		for wakes.Len() > 0 {
			req, _ := wakes.Get()
			names = append(names, req.Name)
			wakes.Done(req)
		}
		return names
	}
	It("should wake for a Node becoming managed and its policy condition transitioning, and not for a heartbeat", func() {
		start()
		_, node := test.NodeClaimAndNode(managedNodeClaim())
		nodeClassLabel := v1.NodeClassLabelKey(object.GVK(cloudProvider.GetSupportedNodeClasses()[0]).GroupKind())
		nodeClass := node.Labels[nodeClassLabel]
		delete(node.Labels, nodeClassLabel)
		node.Status.Conditions = []corev1.NodeCondition{{Type: "BadNode", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Time{Time: env.Clock.Now()}}}
		expectApplied(node)
		// A Node appearing is a change; drain the initial wake before asserting.
		Eventually(drain).Should(Equal([]string{node.Name}))

		node.Labels[nodeClassLabel] = nodeClass
		expectApplied(node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node once it's managed")

		node.Status.Conditions[0].LastHeartbeatTime = metav1.Time{Time: env.Clock.Now().Add(time.Minute)}
		expectApplied(node)
		Consistently(drain).Should(BeEmpty(), "want nothing for a heartbeat")

		node.Status.Conditions[0].Status = corev1.ConditionFalse
		node.Status.Conditions[0].LastTransitionTime = metav1.Time{Time: env.Clock.Now().Add(time.Minute)}
		expectApplied(node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for its policy condition transitioning")
	})

	It("should wake for a reason change a ReasonRegex policy matches on, and not for one no policy reads", func() {
		cloudProvider.RepairPolicy = append(cloudProvider.RepairPolicy, cloudprovider.RepairPolicy{
			ConditionType: "FatalNode", ConditionStatus: corev1.ConditionTrue, ReasonRegex: "^Fatal$",
			TolerationDuration: 30 * time.Minute, TerminationGracePeriod: lo.ToPtr(time.Duration(0)), Action: cloudprovider.ReplaceNode,
		})
		start()
		_, node := test.NodeClaimAndNode(managedNodeClaim())
		now := metav1.Time{Time: env.Clock.Now()}
		node.Status.Conditions = []corev1.NodeCondition{
			{Type: "BadNode", Status: corev1.ConditionTrue, Reason: "Starting", LastTransitionTime: now},
			{Type: "FatalNode", Status: corev1.ConditionTrue, Reason: "Starting", LastTransitionTime: now},
		}
		expectApplied(node)
		Expect(ExpectQuiet(wakes)).To(ContainElement(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(node)}))

		node.Status.Conditions[0].Reason = "Other"
		expectApplied(node)
		Consistently(drain).Should(BeEmpty(), "want nothing for a reason no policy reads")

		node.Status.Conditions[1].Reason = "Fatal"
		expectApplied(node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for a reason its ReasonRegex policy matches on")
	})
})
