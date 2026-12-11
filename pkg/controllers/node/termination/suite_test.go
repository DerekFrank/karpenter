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

package termination_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/operator/logging"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination"
	"sigs.k8s.io/karpenter/pkg/controllers/node/termination/terminator"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

func init() {
	log.SetLogger(logging.NopLogger)
}

var ctx context.Context
var terminationController *termination.Controller
var env *test.Environment
var defaultOwnerRefs = []metav1.OwnerReference{{Kind: "ReplicaSet", APIVersion: "appsv1", Name: "rs", UID: "1234567890"}}
var cloudProvider *fake.CloudProvider
var recorder *test.EventRecorder
var queue *terminator.Queue
var nodeState *clusternode.Store
var clusterState karpentercluster.State

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Termination")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(
		test.WithCRDs(apis.CRDs...),
		test.WithCRDs(v1alpha1.CRDs...),
	)
	ctx = options.ToContext(ctx, test.Options())

	cloudProvider = fake.NewCloudProvider()
	recorder = test.NewEventRecorder()
})

var _ = BeforeEach(func() {
	clusterState = NewClusterState(ctx, env, cloudProvider)
	nodeState = clusterState.Nodes
	queue = terminator.NewQueue(env.Clock, env.Overlay, recorder, clusterState.NodeClaims.Reader, clusterState.Nodes.Reader, clusterState.Pods.Reader)
	terminationController = termination.NewController(env.Clock, env.Overlay, cloudProvider, terminator.NewTerminator(env.Clock, env.Overlay, clusterState.Pods, queue, recorder), recorder, nodeState,
		clusterState.Pods.Reader, clusterState.NodeClaims, clusterState.VolumeAttachments.Reader, clusterState.Lookup)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("Termination", func() {
	var node *corev1.Node
	var nodeClaim *v1.NodeClaim
	var nodePool *v1.NodePool

	BeforeEach(func() {
		env.Clock.SetTime(time.Now())
		cloudProvider.Reset()

		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Finalizers: []string{v1.TerminationFinalizer}}})
		node.Labels[v1.NodePoolLabelKey] = test.NodePool().Name
		cloudProvider.CreatedNodeClaims[node.Spec.ProviderID] = nodeClaim
	})

	AfterEach(func() {
		ExpectCleanedUp(ctx, env.Client)

		// Reset the metrics collectors
		metrics.NodesTerminatedTotal.Reset()
		termination.DurationSeconds.Reset()
		termination.NodeLifetimeDurationSeconds.Reset()
		termination.NodesDrainedTotal.Reset()
	})

	Context("Reconciliation", func() {
		It("should delete nodes", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain, VolumeDetachment, InstanceTerminationInitiation

			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should patch a copy of the store's Node, leaving the store's own as it was", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectStoreObjectUnchangedBy(clusterState.Nodes.Reader, node.Name, func() {
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			})
			Expect(ExpectNodeExists(ctx, env.Client, node.Name).Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
		})
		It("should patch a copy of the store's NodeClaim, leaving the store's own as it was", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectStoreObjectUnchangedBy(clusterState.NodeClaims.Reader, nodeClaim.Name, func() {
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			})
			Expect(ExpectExists(ctx, env.Client, nodeClaim).DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("should delete nodes without nodeclaims", func() {
			ExpectApplied(ctx, env.Client, node)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			// Drain + VolumeDetachment + InstanceTermination (skipped)
			// We don't requeue because we're not updating the status condition of a NodeClaim
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should delete nodes with duplicate nodeclaims", func() {
			nodeClaim2 := nodeClaim.DeepCopy()
			nodeClaim.Name = fmt.Sprintf("%s-2", nodeClaim.Name)
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodeClaim2)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			// Drain + VolumeDetachment + InstanceTermination (skipped)
			// We don't requeue because we're not updating the status condition of a NodeClaim
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should ignore nodes not managed by this Karpenter instance", func() {
			delete(node.Labels, "karpenter.test.sh/testnodeclass")
			node.Labels = lo.Assign(node.Labels, map[string]string{"karpenter.test.sh/unmanagednodeclass": "default"})
			ExpectApplied(ctx, env.Client, node)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectExists(ctx, env.Client, node)
		})
		It("should not delete another provider's NodeClaim that shares a managed Node's providerID", func() {
			// The NodeClaim of a node class this cloud provider doesn't support isn't the managed Node's, even with its
			// providerID: termination finds the Node's NodeClaim among the managed NodeClaims only.
			foreign := nodeClaim.DeepCopy()
			foreign.Name = fmt.Sprintf("%s-foreign", nodeClaim.Name)
			foreign.Spec.NodeClassRef = &v1.NodeClassReference{Group: "karpenter.test.sh", Kind: "UnmanagedNodeClass", Name: "default"}
			ExpectApplied(ctx, env.Client, node, foreign)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			// No managed NodeClaim has the providerID, so the Node terminates as one without a NodeClaim.
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectNotFound(ctx, env.Client, node)
			foreign = ExpectExists(ctx, env.Client, foreign)
			Expect(foreign.DeletionTimestamp.IsZero()).To(BeTrue())
			Expect(cloudProvider.DeleteCalls).To(BeEmpty())
		})
		It("should delete nodeclaims associated with nodes", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain, VolumeDetachment, InstanceTerminationInitiation
			nc := ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nc.StatusConditions().Get(v1.ConditionTypeInstanceTerminating).IsTrue()).To(BeTrue())
			ExpectNodeExists(ctx, env.Client, node.Name)

			// The final reconciliation should call get, see the "instance" is terminated, and remove the node.
			// We should have deleted the NodeClaim from the node termination controller, so removing it's finalizer should result in it being removed.
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectFinalizersRemoved(ctx, env.Client, nodeClaim)
			ExpectNotFound(ctx, env.Client, node, nodeClaim)
		})
		It("should not race if deleting nodes in parallel", func() {
			nodes := lo.Times(10, func(_ int) *corev1.Node {
				return test.NodeClaimLinkedNode(nodeClaim)
			})
			for _, node := range nodes {
				ExpectApplied(ctx, env.Client, node, nodeClaim)
				Expect(env.Client.Delete(ctx, node)).To(Succeed())
				*node = *ExpectNodeExists(ctx, env.Client, node.Name)
			}

			// Reconcile four times for each stage: drain, volume detachment, instance termination initiation, and
			// instance termination verification.
			for range 4 {
				var wg sync.WaitGroup
				// this is enough to trip the race detector
				for i := range nodes {
					wg.Add(1)
					go func(node *corev1.Node) {
						defer GinkgoRecover()
						defer wg.Done()
						ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))
						if i == 0 {
							env.Clock.Step(2 * termination.MinDrainTime)
						}
					}(nodes[i])
				}
				wg.Wait()
			}
			for _, node := range nodes {
				ExpectNotFound(ctx, env.Client, node)
			}
		})
		It("should exclude nodes from load balancers when terminating", func() {
			labels := map[string]string{"foo": "bar"}
			pod := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: defaultOwnerRefs,
					Labels:          labels,
				},
			})
			// Create a fully blocking PDB to prevent the node from being deleted before we can observe its labels
			pdb := test.PodDisruptionBudget(test.PDBOptions{
				Labels:         labels,
				MaxUnavailable: new(intstr.FromInt(0)),
			})

			ExpectApplied(ctx, env.Client, node, nodeClaim, pod, pdb)
			ExpectManualBinding(ctx, env.Client, pod, node)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			// We only reconcile once since this label should be applied before draining the node
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation

			node = ExpectNodeExists(ctx, env.Client, node.Name)
			Expect(node.Labels[corev1.LabelNodeExcludeBalancers]).Should(Equal("karpenter"))
		})
		It("should not evict pods that tolerate karpenter disruption taint with equal operator", func() {
			podEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podSkip := test.Pod(test.PodOptions{
				NodeName:    node.Name,
				Tolerations: []corev1.Toleration{{Key: v1.DisruptedTaintKey, Operator: corev1.TolerationOpEqual, Effect: v1.DisruptedNoScheduleTaint.Effect, Value: v1.DisruptedNoScheduleTaint.Value}},
				ObjectMeta:  metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict, podSkip)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			env.Clock.Step(2 * termination.MinDrainTime)
			Expect(queue.Has(podSkip)).To(BeFalse())
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podEvict))

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Expect podEvict to be evicting, and delete it
			EventuallyExpectTerminating(ctx, env.Client, podEvict)
			ExpectDeleted(ctx, env.Client, podEvict)

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should not evict pods that tolerate karpenter disruption taint with exists operator", func() {
			podEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podSkip := test.Pod(test.PodOptions{
				NodeName:    node.Name,
				Tolerations: []corev1.Toleration{{Key: v1.DisruptedTaintKey, Operator: corev1.TolerationOpExists, Effect: v1.DisruptedNoScheduleTaint.Effect}},
				ObjectMeta:  metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict, podSkip)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			Expect(queue.Has(podSkip)).To(BeFalse())
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podEvict))

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Expect podEvict to be evicting, and delete it
			EventuallyExpectTerminating(ctx, env.Client, podEvict)
			ExpectDeleted(ctx, env.Client, podEvict)

			Expect(queue.Has(podSkip)).To(BeFalse())

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should evict pods that tolerate the node.kubernetes.io/unschedulable taint", func() {
			podEvict := test.Pod(test.PodOptions{
				NodeName:    node.Name,
				Tolerations: []corev1.Toleration{{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
				ObjectMeta:  metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podEvict))

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Expect podEvict to be evicting, and delete it
			EventuallyExpectTerminating(ctx, env.Client, podEvict)
			ExpectDeleted(ctx, env.Client, podEvict)

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should delete nodes that have pods without an ownerRef", func() {
			pod := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: nil,
				},
			})

			ExpectApplied(ctx, env.Client, node, nodeClaim, pod)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))

			// Expect pod with no owner ref to be enqueued for eviction
			EventuallyExpectTerminating(ctx, env.Client, pod)

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Delete no owner refs pod to simulate successful eviction
			ExpectDeleted(ctx, env.Client, pod)

			// Reconcile node to evict pod and delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should delete nodes with terminal pods", func() {
			podEvictPhaseSucceeded := test.Pod(test.PodOptions{
				NodeName: node.Name,
				Phase:    corev1.PodSucceeded,
			})
			podEvictPhaseFailed := test.Pod(test.PodOptions{
				NodeName: node.Name,
				Phase:    corev1.PodFailed,
			})

			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvictPhaseSucceeded, podEvictPhaseFailed)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			// Trigger Termination Controller, which should ignore these pods and delete the node
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and DrainInitiation
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // Drain, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should fail to evict pods that violate a PDB", func() {
			minAvailable := intstr.FromInt32(1)
			labelSelector := map[string]string{test.RandomName(): test.RandomName()}
			pdb := test.PodDisruptionBudget(test.PDBOptions{
				Labels: labelSelector,
				// Don't let any pod evict
				MinAvailable: &minAvailable,
			})
			podNoEvict := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Labels:          labelSelector,
					OwnerReferences: defaultOwnerRefs,
				},
				Phase: corev1.PodRunning,
			})

			ExpectApplied(ctx, env.Client, node, nodeClaim, podNoEvict, pdb)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			env.Clock.Step(2 * termination.MinDrainTime)

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Expect podNoEvict to be added to the queue
			Expect(queue.Has(podNoEvict)).To(BeTrue())

			// Attempt to evict the pod
			ExpectRequeued(ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podNoEvict)))

			// Expect podNoEvict to fail eviction due to PDB, and be retried
			Expect(queue.Has(podNoEvict)).To(BeTrue())

			// Delete pod to simulate successful eviction
			ExpectDeleted(ctx, env.Client, podNoEvict)
			ExpectNotFound(ctx, env.Client, podNoEvict)

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should evict pods in order and wait until pods are fully deleted", func() {
			daemonEvict := test.DaemonSet()
			daemonNodeCritical := test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{PriorityClassName: "system-node-critical"}})
			daemonClusterCritical := test.DaemonSet(test.DaemonSetOptions{PodOptions: test.PodOptions{PriorityClassName: "system-cluster-critical"}})
			ExpectApplied(ctx, env.Client, daemonEvict, daemonNodeCritical, daemonClusterCritical)

			podEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podDaemonEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               "DaemonSet",
				Name:               daemonEvict.Name,
				UID:                daemonEvict.UID,
				Controller:         new(true),
				BlockOwnerDeletion: new(true),
			}}}})
			podNodeCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-node-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podClusterCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-cluster-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podDaemonNodeCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-node-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               "DaemonSet",
				Name:               daemonNodeCritical.Name,
				UID:                daemonNodeCritical.UID,
				Controller:         new(true),
				BlockOwnerDeletion: new(true),
			}}}})
			podDaemonClusterCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-cluster-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               "DaemonSet",
				Name:               daemonClusterCritical.Name,
				UID:                daemonClusterCritical.UID,
				Controller:         new(true),
				BlockOwnerDeletion: new(true),
			}}}})

			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict, podNodeCritical, podClusterCritical, podDaemonEvict, podDaemonNodeCritical, podDaemonClusterCritical)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())

			podGroups := [][]*corev1.Pod{{podEvict}, {podDaemonEvict}, {podNodeCritical, podClusterCritical}, {podDaemonNodeCritical, podDaemonClusterCritical}}
			for i, podGroup := range podGroups {
				node = ExpectNodeExists(ctx, env.Client, node.Name)
				for _, p := range podGroup {
					ExpectPodExists(ctx, env.Client, p.Name, p.Namespace)
				}
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
				ExpectNodeWithNodeClaimDraining(env.Client, node.Name)
				for _, pod := range podGroup {
					ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))
				}
				// Start draining the pod group, but don't complete it yet
				EventuallyExpectTerminating(ctx, env.Client, lo.Map(podGroup, func(p *corev1.Pod, _ int) client.Object { return p })...)

				// Look at the next pod group and ensure that none of the pods have started terminating on it
				if i != len(podGroups)-1 {
					for _, pod := range podGroups[i+1] {
						Expect(queue.Has(pod)).To(BeFalse())
					}
				}
				// Expect that the pods are deleted -- which should unblock the next pod group
				ExpectDeleted(ctx, env.Client, lo.Map(podGroup, func(p *corev1.Pod, _ int) client.Object { return p })...)
			}

			// Reconcile to delete node
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should evict non-critical pods first", func() {
			podEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podNodeCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-node-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			podClusterCritical := test.Pod(test.PodOptions{NodeName: node.Name, PriorityClassName: "system-cluster-critical", ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})

			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict, podNodeCritical, podClusterCritical)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation (non-critical)
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podEvict))

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Expect podEvict to be evicting, and delete it
			EventuallyExpectTerminating(ctx, env.Client, podEvict)
			ExpectDeleted(ctx, env.Client, podEvict)

			// Expect the critical pods to be evicted and deleted
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation (critical)
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podNodeCritical))
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podClusterCritical))

			EventuallyExpectTerminating(ctx, env.Client, podNodeCritical, podClusterCritical)
			ExpectDeleted(ctx, env.Client, podNodeCritical)
			ExpectDeleted(ctx, env.Client, podClusterCritical)

			// Reconcile to delete node
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should not evict static pods", func() {
			podEvict := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			ExpectApplied(ctx, env.Client, node, nodeClaim, podEvict)

			podNoEvict := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "v1",
						Kind:       "Node",
						Name:       node.Name,
						UID:        node.UID,
					}},
				},
			})
			ExpectApplied(ctx, env.Client, podNoEvict)

			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podEvict))

			// Expect mirror pod to not be queued for eviction
			Expect(queue.Has(podNoEvict)).To(BeFalse())

			// Expect podEvict to be enqueued for eviction then be successful
			EventuallyExpectTerminating(ctx, env.Client, podEvict)

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Delete pod to simulate successful eviction
			ExpectDeleted(ctx, env.Client, podEvict)

			// Reconcile to delete node
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should not delete nodes until all pods are deleted", func() {
			pods := test.Pods(2, test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			ExpectApplied(ctx, env.Client, node, nodeClaim, pods[0], pods[1])
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsUnknown()).To(BeTrue())

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[0]))
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[1]))

			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsUnknown()).To(BeTrue())
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).Reason).To(Equal("Draining"))

			// Expect the pods to be evicted
			EventuallyExpectTerminating(ctx, env.Client, pods[0], pods[1])

			// Expect node to exist and be draining, but not deleted
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainValidation
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsUnknown()).To(BeTrue())
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).Reason).To(Equal("Draining"))

			ExpectDeleted(ctx, env.Client, pods[1])

			// Expect node to exist and be draining, but not deleted
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain Validation
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			ExpectDeleted(ctx, env.Client, pods[0])

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsTrue()).To(BeTrue())
		})
		It("should delete nodes with no underlying instance even if not fully drained", func() {
			pods := test.Pods(2, test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			ExpectApplied(ctx, env.Client, node, nodeClaim, pods[0], pods[1])

			// Make Node NotReady since it's automatically marked as Ready on first deploy
			ExpectMakeNodesNotReady(ctx, env.Client, env.Clock, node)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[0]))
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[1]))

			// Expect the pods to be evicted
			EventuallyExpectTerminating(ctx, env.Client, pods[0], pods[1])

			// Expect node to exist and be draining, but not deleted
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainValidation
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// After this, the node still has one pod that is evicting.
			ExpectDeleted(ctx, env.Client, pods[1])

			// Remove the node from created nodeclaims so that the cloud provider returns DNE
			cloudProvider.CreatedNodeClaims = map[string]*v1.NodeClaim{}

			// Reconcile to delete node
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should not delete nodes with no underlying instance if the node is still Ready", func() {
			pods := test.Pods(2, test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			ExpectApplied(ctx, env.Client, node, nodeClaim, pods[0], pods[1])

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[0]))
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pods[1]))

			// Expect the pods to be evicted
			EventuallyExpectTerminating(ctx, env.Client, pods[0], pods[1])

			// Expect node to exist and be draining, but not deleted
			env.Clock.Step(2 * termination.MinDrainTime)
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainValidation
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// After this, the node still has one pod that is evicting.
			ExpectDeleted(ctx, env.Client, pods[1])

			// Remove the node from created nodeclaims so that the cloud provider returns DNE
			cloudProvider.CreatedNodeClaims = map[string]*v1.NodeClaim{}

			// Reconcile to try to delete the node, but don't succeed because the readiness condition
			// of the node still won't let us delete it
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))
			ExpectExists(ctx, env.Client, node)
		})
		It("should bypass pods which are stuck terminating past their grace period", func() {
			pod := test.Pod(test.PodOptions{NodeName: node.Name, ObjectMeta: metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs}})
			env.Clock.SetTime(time.Now()) // make our fake clock match the pod creation time
			ExpectApplied(ctx, env.Client, node, nodeClaim, pod)

			// Before grace period, node should not delete
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))

			ExpectNodeExists(ctx, env.Client, node.Name)
			EventuallyExpectTerminating(ctx, env.Client, pod)
			// The eviction returns no object, so the overlay can't apply it: the drain reads the pod's deletion from the
			// pod store, which sees it after the client's cache does.
			Eventually(func() bool {
				e, ok := clusterState.Pods.Get(client.ObjectKeyFromObject(pod))
				return ok && !e.Object.DeletionTimestamp.IsZero()
			}).Should(BeTrue())

			// After grace period, node should delete. The deletion timestamps are from etcd which we can't control, so
			// to eliminate test-flakiness we reset the time to current time + 90 seconds instead of just advancing
			// the clock by 90 seconds.
			env.Clock.SetTime(time.Now().Add(90 * time.Second))
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)
		})
		It("should not evict a new pod with the same name using the old pod's eviction queue key", func() {
			pod := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Name:            "test-pod",
					OwnerReferences: defaultOwnerRefs,
				},
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, pod)

			// Trigger Termination Controller
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation

			// Don't trigger a call into the queue to make sure that we effectively aren't triggering eviction
			// We'll use this to try to leave pods in the queue

			// Expect node to exist and be draining
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)

			// Delete the pod directly to act like something else is doing the pod termination
			ExpectDeleted(ctx, env.Client, pod)

			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // DrainValidation, VolumeDetachment, InstanceTerminationInitiation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationValidation
			ExpectNotFound(ctx, env.Client, node)

			// Expect that the old pod's key still exists in the queue
			Expect(queue.Has(pod)).To(BeTrue())

			// Re-create the pod and node, it should now have the same name, but a different UUID
			node = test.Node(test.NodeOptions{
				ObjectMeta: metav1.ObjectMeta{
					Finalizers: []string{v1.TerminationFinalizer},
				},
			})
			pod = test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Name:            "test-pod",
					OwnerReferences: defaultOwnerRefs,
				},
			})
			ExpectApplied(ctx, env.Client, node, pod)

			// Check if the queue has seen the pod (it shouldn't because its got a different UUID)
			Expect(queue.Has(pod)).To(BeFalse())

			Consistently(func(g Gomega) {
				g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod)).To(Succeed())
				g.Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())
			}, ReconcilerPropagationTime, RequestInterval).Should(Succeed())
		})
		It("should preemptively delete pods to satisfy their terminationGracePeriodSeconds", func() {
			nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Second * 300}
			nodeClaim.Annotations = map[string]string{
				v1.NodeClaimTerminationTimestampAnnotationKey: env.Clock.Now().Add(nodeClaim.Spec.TerminationGracePeriod.Duration).Format(time.RFC3339),
			}
			pod := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						v1.DoNotDisruptAnnotationKey: "true",
					},
					OwnerReferences: defaultOwnerRefs,
				},
				TerminationGracePeriodSeconds: new(int64(300)),
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, pod)

			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))

			ExpectNodeExists(ctx, env.Client, node.Name)
			pod = ExpectExists(ctx, env.Client, pod)
			Expect(pod.DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("should not gate past-deadline pods behind graceful eviction of earlier tiers", func() {
			// Regression guard: a critical pod past its force-delete threshold must be
			// enqueued even when a non-critical pod is still a graceful-eviction candidate
			// in an earlier tier. Otherwise, a PDB on the non-critical pod could hold up a
			// past-deadline system-critical pod.
			nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Second * 300}
			nodeClaim.Annotations = map[string]string{
				v1.NodeClaimTerminationTimestampAnnotationKey: env.Clock.Now().Add(nodeClaim.Spec.TerminationGracePeriod.Duration).Format(time.RFC3339),
			}
			// Non-critical pod: TGP=30s fits in the remaining 300s → graceful eviction.
			podNonCritical := test.Pod(test.PodOptions{
				NodeName:                      node.Name,
				ObjectMeta:                    metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
				TerminationGracePeriodSeconds: new(int64(30)),
			})
			// Critical pod: TGP=600s would extend past the deadline → force-delete-eligible.
			// Under the pre-split code this pod sat in a later tier and would never be
			// enqueued while podNonCritical remained in tier 0.
			podCritical := test.Pod(test.PodOptions{
				NodeName:                      node.Name,
				PriorityClassName:             "system-node-critical",
				ObjectMeta:                    metav1.ObjectMeta{OwnerReferences: defaultOwnerRefs},
				TerminationGracePeriodSeconds: new(int64(600)),
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, podNonCritical, podCritical)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(podCritical))

			podCritical = ExpectExists(ctx, env.Client, podCritical)
			Expect(podCritical.DeletionTimestamp.IsZero()).To(BeFalse())
		})
		It("should only delete pods when their terminationGracePeriodSeconds is less than the the node's remaining terminationGracePeriod", func() {
			nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Second * 300}
			nodeClaim.Annotations = map[string]string{
				v1.NodeClaimTerminationTimestampAnnotationKey: env.Clock.Now().Add(nodeClaim.Spec.TerminationGracePeriod.Duration).Format(time.RFC3339),
			}
			pod := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						v1.DoNotDisruptAnnotationKey: "true",
					},
					OwnerReferences: defaultOwnerRefs,
				},
				TerminationGracePeriodSeconds: new(int64(60)),
			})
			env.Clock.SetTime(time.Now())
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, pod)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())

			// expect pod still exists
			env.Clock.Step(90 * time.Second)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)
			ExpectNodeExists(ctx, env.Client, node.Name)
			pod = ExpectExists(ctx, env.Client, pod)
			Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())

			// The pod should be deleted 60 seconds before the node's TGP expires
			env.Clock.Step(175 * time.Second)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))
			pod = ExpectExists(ctx, env.Client, pod)
			Expect(pod.DeletionTimestamp.IsZero()).To(BeFalse())

		})
		It("should update deletion timestamp for terminating pods when it is after node deletion timestamp", func() {
			nodeClaim.Spec.TerminationGracePeriod = &metav1.Duration{Duration: time.Second * 300}
			env.Clock.SetTime(time.Now())
			// Use env.Clock for annotation so the terminator's injected-clock computation is consistent.
			// Setting nodeTerminationTimestamp = env.Clock.Now() + TGP ensures that when the terminator
			// computes remaining = nodeTerminationTimestamp.Sub(t.clock.Now()), it gets the expected value.
			nodeTerminationTimestamp := env.Clock.Now().Add(nodeClaim.Spec.TerminationGracePeriod.Duration)
			nodeClaim.Annotations = map[string]string{
				v1.NodeClaimTerminationTimestampAnnotationKey: nodeTerminationTimestamp.Format(time.RFC3339),
			}
			pod := test.Pod(test.PodOptions{
				NodeName: node.Name,
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						v1.DoNotDisruptAnnotationKey: "true",
					},
					OwnerReferences: defaultOwnerRefs,
				},
				TerminationGracePeriodSeconds: new(int64(6000)),
			})
			ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, pod)
			ExpectDeletionTimestampSet(ctx, env.Client, pod)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())

			// expect pod still exists
			env.Clock.Step(90 * time.Second)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // DrainInitiation
			ExpectReconcileSucceeded(ctx, queue, client.ObjectKeyFromObject(pod))
			ExpectNodeWithNodeClaimDraining(env.Client, node.Name)
			ExpectNodeExists(ctx, env.Client, node.Name)
			pod = ExpectExists(ctx, env.Client, pod)
			Expect(pod.DeletionGracePeriodSeconds).ToNot(BeNil())
			Expect(*pod.DeletionGracePeriodSeconds).To(BeNumerically("~", 210, 15))
		})

		It("should not finish draining until minDrainTime has passed", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)

			// First reconcile: should taint node and start draining
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and DrainInitiation

			// Verify node is tainted and NodeClaim condition is set to "Draining"
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(node.Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsUnknown()).To(BeTrue())

			// Should still be requeueing as minDrainTime has not passed
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			env.Clock.Step(termination.MinDrainTime - 2*time.Second)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))

			// Should proceed with drain completion, after minDrainTime has passed
			env.Clock.Step(termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
			Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeDrained).IsTrue()).To(BeTrue())

			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))
			ExpectNotFound(ctx, env.Client, node)
		})
		Context("VolumeAttachments", func() {
			It("should wait for volume attachments", func() {
				va := test.VolumeAttachment(test.VolumeAttachmentOptions{
					NodeName:   node.Name,
					VolumeName: "foo",
				})
				ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, va)
				Expect(env.Client.Delete(ctx, node)).To(Succeed())
				ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsUnknown()).To(BeTrue())

				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
				env.Clock.Step(2 * termination.MinDrainTime)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain, VolumeDetachmentInitiation
				ExpectExists(ctx, env.Client, node)
				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsUnknown()).To(BeTrue())
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).Reason).To(Equal("AwaitingVolumeDetachment"))

				ExpectDeleted(ctx, env.Client, va)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // VolumeDetachmentFinalization, InstanceTerminationInitiation
				ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization
				ExpectNotFound(ctx, env.Client, node)

				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsTrue()).To(BeTrue())
			})
			It("should only wait for volume attachments associated with drainable pods", func() {
				vaDrainable := test.VolumeAttachment(test.VolumeAttachmentOptions{
					NodeName:   node.Name,
					VolumeName: "foo",
				})
				vaNonDrainable := test.VolumeAttachment(test.VolumeAttachmentOptions{
					NodeName:   node.Name,
					VolumeName: "bar",
				})
				pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
					VolumeName: "bar",
				})
				pod := test.Pod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						OwnerReferences: defaultOwnerRefs,
					},
					Tolerations: []corev1.Toleration{{
						Key:      v1.DisruptedTaintKey,
						Operator: corev1.TolerationOpExists,
					}},
					PersistentVolumeClaims: []string{pvc.Name},
				})
				ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, vaDrainable, vaNonDrainable, pod, pvc)
				ExpectManualBinding(ctx, env.Client, pod, node)
				Expect(env.Client.Delete(ctx, node)).To(Succeed())

				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
				env.Clock.Step(2 * termination.MinDrainTime)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain
				ExpectExists(ctx, env.Client, node)
				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsUnknown()).To(BeTrue())
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).Reason).To(Equal("AwaitingVolumeDetachment"))

				ExpectDeleted(ctx, env.Client, vaDrainable)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // VolumeDetachment, InstanceTerminationInitiation
				ExpectExists(ctx, env.Client, node)
				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsTrue()).To(BeTrue())

				ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization
				ExpectNotFound(ctx, env.Client, node)
			})
			It("should wait for volume attachments until the nodeclaim's termination grace period expires", func() {
				va := test.VolumeAttachment(test.VolumeAttachmentOptions{
					NodeName:   node.Name,
					VolumeName: "foo",
				})
				nodeClaim.Annotations = map[string]string{
					v1.NodeClaimTerminationTimestampAnnotationKey: env.Clock.Now().Add(time.Minute).Format(time.RFC3339),
				}
				ExpectApplied(ctx, env.Client, node, nodeClaim, nodePool, va)
				Expect(env.Client.Delete(ctx, node)).To(Succeed())

				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
				env.Clock.Step(2 * termination.MinDrainTime)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain, VolumeDetachment
				ExpectExists(ctx, env.Client, node)
				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsUnknown()).To(BeTrue())
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).Reason).To(Equal("AwaitingVolumeDetachment"))

				env.Clock.Step(5 * time.Minute)
				ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // VolumeDetachment, InstanceTerminationInitation
				ExpectExists(ctx, env.Client, node)
				nodeClaim = ExpectExists(ctx, env.Client, nodeClaim)
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).IsFalse()).To(BeTrue())
				Expect(nodeClaim.StatusConditions().Get(v1.ConditionTypeVolumesDetached).Reason).To(Equal("TerminationGracePeriodElapsed"))

				ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization
				ExpectNotFound(ctx, env.Client, node)
			})
		})
	})
	Context("Metrics", func() {
		It("should fire the terminationSummary metric when deleting nodes", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			env.Clock.Step(2 * termination.MinDrainTime)
			// Reconcile twice, once to set the NodeClaim to terminating, another to check the instance termination status (and delete the node).
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // Drain, VolumeDetachment, InstanceTerminationInitation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization

			m, ok := FindMetricWithLabelValues("karpenter_nodes_termination_duration_seconds", map[string]string{metrics.NodePoolLabel: node.Labels[v1.NodePoolLabelKey]})
			Expect(ok).To(BeTrue())
			Expect(m.GetSummary().GetSampleCount()).To(BeNumerically("==", 1))
		})
		It("should fire the nodesTerminated counter metric when deleting nodes", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Drain, VolumeDetachment, InstanceTerminationInitiation
			ExpectMetricCounterValue(termination.NodesDrainedTotal, 1, map[string]string{metrics.NodePoolLabel: node.Labels[v1.NodePoolLabelKey]})
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization

			m, ok := FindMetricWithLabelValues("karpenter_nodes_terminated_total", map[string]string{metrics.NodePoolLabel: node.Labels[v1.NodePoolLabelKey]})
			Expect(ok).To(BeTrue())
			Expect(lo.FromPtr(m.GetCounter().Value)).To(BeNumerically("==", 1))
		})
		It("should fire the lifetime duration histogram metric when deleting nodes", func() {
			ExpectApplied(ctx, env.Client, node, nodeClaim)
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			node = ExpectNodeExists(ctx, env.Client, node.Name)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // Taint and Start Drain
			env.Clock.Step(2 * termination.MinDrainTime)
			ExpectRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node)))    // Drain, VolumeDetachment, InstanceTerminationInitation
			ExpectNotRequeued(ExpectReconcileSucceeded(ctx, terminationController, client.ObjectKeyFromObject(node))) // InstanceTerminationFinalization

			m, ok := FindMetricWithLabelValues("karpenter_nodes_lifetime_duration_seconds", map[string]string{metrics.NodePoolLabel: node.Labels[v1.NodePoolLabelKey]})
			Expect(ok).To(BeTrue())
			Expect(lo.FromPtr(m.GetHistogram().SampleCount)).To(BeNumerically("==", 1))
		})
	})
})

func ExpectNodeWithNodeClaimDraining(c client.Client, nodeName string) *corev1.Node {
	GinkgoHelper()
	node := ExpectNodeExists(ctx, c, nodeName)
	Expect(node.Spec.Taints).To(ContainElement(v1.DisruptedNoScheduleTaint))
	Expect(lo.Contains(node.Finalizers, v1.TerminationFinalizer)).To(BeTrue())
	Expect(node.DeletionTimestamp).ToNot(BeNil())
	return node
}

func ExpectNotRequeued(result reconcile.Result) {
	GinkgoHelper()
	//nolint:staticcheck
	Expect(result.Requeue == false && result.RequeueAfter == time.Duration(0)).To(BeTrue())
}

func ExpectRequeued(result reconcile.Result) {
	GinkgoHelper()
	//nolint:staticcheck
	Expect(result.Requeue || result.RequeueAfter != time.Duration(0)).To(BeTrue())
}

var _ = Describe("Termination Wakes", func() {
	var nodes *clusternode.Store
	var wakes workqueue.TypedRateLimitingInterface[reconcile.Request]
	var node *corev1.Node
	BeforeEach(func() {
		ctx := options.ToContext(ctx, test.Options())
		nodes = nodeState
		c := termination.NewController(env.Clock, env.Overlay, cloudProvider, terminator.NewTerminator(env.Clock, env.Overlay, clusterState.Pods, queue, recorder), recorder, nodes,
			clusterState.Pods.Reader, clusterState.NodeClaims, clusterState.VolumeAttachments.Reader, clusterState.Lookup)
		m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
			Scheme:     scheme.Scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Controller: config.Controller{SkipNameValidation: new(true)},
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(c.Register(ctx, m)).To(Succeed())
		wakes = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(wakes.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(c.Draining().Start(started, wakes)).To(Succeed())
		_, node = test.NodeClaimAndNode()
		node.Finalizers = []string{v1.TerminationFinalizer}
		ExpectApplied(ctx, env.Client, node)
		// A Node appearing is a change; drain the initial wake, until the queue is quiet, before the spec starts.
		ExpectQuiet(wakes)
	})
	AfterEach(func() { ExpectFinalizersRemoved(ctx, env.Client, node) })
	drain := func() []string {
		var names []string
		for wakes.Len() > 0 {
			req, _ := wakes.Get()
			names = append(names, req.Name)
			wakes.Done(req)
		}
		return names
	}
	bind := func() *corev1.Pod {
		GinkgoHelper()
		pod := test.Pod(test.PodOptions{NodeName: node.Name})
		ExpectApplied(ctx, env.Client, pod)
		return pod
	}
	It("should not wake for pods on a Node that isn't deleting", func() {
		bind()
		Consistently(drain).Should(BeEmpty())
	})
	It("should wake for a deleting Node whose pods bind or leave, and not when their status changes", func() {
		pod := bind()
		ExpectDeletionTimestampSet(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node once it's deleting")

		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		// Each step drains the queue until it's quiet first, so a late wake of the step before can't stand in for its own.
		ExpectQuiet(wakes)
		Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
		Consistently(drain).Should(BeEmpty(), "want nothing for the pod's status")

		bind()
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for a pod binding to it")
		ExpectQuiet(wakes)
		ExpectDeleted(ctx, env.Client, pod)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for a pod leaving it")
	})
	It("should wake for a deleting Node whose Ready status changes", func() {
		ExpectDeletionTimestampSet(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node once it's deleting")

		stored := ExpectExists(ctx, env.Client, node)
		ready := nodeutils.GetCondition(stored, corev1.NodeReady).Status
		next := lo.Ternary(ready == corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionTrue)
		stored.Status.Conditions = lo.Reject(stored.Status.Conditions, func(c corev1.NodeCondition, _ int) bool { return c.Type == corev1.NodeReady })
		stored.Status.Conditions = append(stored.Status.Conditions, corev1.NodeCondition{Type: corev1.NodeReady, Status: next})
		ExpectApplied(ctx, env.Client, stored)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for its Ready status changing")
	})
	It("should wake for a deleting Node whose VolumeAttachments attach or detach", func() {
		ExpectDeletionTimestampSet(ctx, env.Client, node)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node once it's deleting")

		ExpectQuiet(wakes)
		va := test.VolumeAttachment(test.VolumeAttachmentOptions{NodeName: node.Name, VolumeName: "foo"})
		ExpectApplied(ctx, env.Client, va)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for a VolumeAttachment attaching to it")
		ExpectQuiet(wakes)
		ExpectApplied(ctx, env.Client, test.VolumeAttachment(test.VolumeAttachmentOptions{NodeName: "other", VolumeName: "bar"}))
		Consistently(drain).Should(BeEmpty(), "want nothing for a VolumeAttachment to another Node")
		ExpectDeleted(ctx, env.Client, va)
		Eventually(drain).Should(Equal([]string{node.Name}), "want the Node for its VolumeAttachment detaching")
	})
})
