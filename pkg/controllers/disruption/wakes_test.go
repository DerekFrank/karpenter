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
	"sync/atomic"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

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

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

var _ = Describe("Wakes", func() {
	var emptiness *disruption.Emptiness
	var controller *disruption.Controller
	var wakes workqueue.TypedRateLimitingInterface[reconcile.Request]
	var nodePool *v1.NodePool
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	register := func(c *disruption.Controller) {
		GinkgoHelper()
		m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
			Scheme:     scheme.Scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Controller: config.Controller{SkipNameValidation: new(true)},
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(c.Register(ctx, m)).To(Succeed())
	}
	drain := func() bool {
		found := wakes.Len() > 0
		for wakes.Len() > 0 {
			req, _ := wakes.Get()
			wakes.Done(req)
		}
		return found
	}
	// nothingToDo runs emptiness on a cluster with no empty node, which finds nothing to do and marks the cluster
	// consolidated.
	nothingToDo := func() {
		GinkgoHelper()
		Expect(emptiness.IsConsolidated()).To(BeFalse())
		cmds, err := emptiness.ComputeCommands(ctx, map[string]int{})
		Expect(err).ToNot(HaveOccurred())
		Expect(cmds).To(BeEmpty())
	}
	BeforeEach(func() {
		emptiness = disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cs.NodeClaims, cs.Nodes, cs.Pods.Reader, cs.InstanceTypes, cs.NodePools, env.Overlay, prov, cloudProvider, recorder, queue), disruption.WithValidator(NopValidator{}))
		controller = disruption.NewController(ctx, env.Clock, env.Overlay, prov, cloudProvider, recorder, cs.NodeClaims, cs.Nodes, cs.Cluster.Reader, cs.Pods.Reader, cs.InstanceTypes, cs.RepairPolicyMatcher, cs.NodePools, queue, disruption.WithMethods(emptiness))
		register(controller)
		wakes = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(wakes.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(controller.Wakes().Start(started, wakes)).To(Succeed())

		nodePool = test.NodePool()
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
		ExpectMakeNodesAndNodeClaimsInitialized(ctx, env.Client, env.Clock, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
		Eventually(drain).Should(BeTrue(), "want a wake for the new node")
		ExpectQuiet(wakes)
	})
	It("should wake on the pods and node changes consolidation decides on, and not on pod status or nominations", func() {
		pod := test.Pod(test.PodOptions{NodeName: node.Name})
		ExpectApplied(ctx, env.Client, pod)
		Eventually(drain).Should(BeTrue(), "want a wake for the pod binding")
		ExpectQuiet(wakes)

		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
		expectNominated(nodeClaim.Name)
		Consistently(drain, 200*time.Millisecond).Should(BeFalse(), "want nothing for the pod's status or the node's nomination")

		pod.Annotations = map[string]string{v1.DoNotDisruptAnnotationKey: "true"}
		ExpectApplied(ctx, env.Client, pod)
		Eventually(drain).Should(BeTrue(), "want a wake for the pod's do-not-disrupt annotation")
		ExpectQuiet(wakes)

		// A nominated node is refused its deletion mark, so the nomination lapses first.
		env.Clock.Step(nodeclaim.NominationWindow(ctx) + time.Second)
		ExpectMarkedForDeletion(queue.Deletion(), nodeClaim.Name)
		Expect(drain()).To(BeTrue(), "want a wake for the node's deletion mark")
	})
	It("should wake when a NodePool's drift back-off window arms, and read it as ended at its end, which nothing lapses", func() {
		Expect(driftBackoff.Fail(nodePool, env.Clock.Now())).To(BeTrue())
		Expect(drain()).To(BeTrue(), "want a wake for the window arming")
		ExpectQuiet(wakes)

		_, until, _ := driftBackoff.Get(nodePool)
		env.Clock.Step(until.Sub(env.Clock.Now()))
		Expect(driftBackedOff(nodePool)).To(BeFalse(), "the window, read at its end")
		// The window's end is no change to the NodePool's entry: the controller requeues itself for it instead
		// (Drift back-off, "becomes eligible again once the back-off window elapses").
		Expect(wakes.Len()).To(BeZero(), "want no wake for the window's end")
	})
	It("should skip consolidation until a change, and revalidate once the revalidation period passes", func() {
		nothingToDo()
		Expect(emptiness.IsConsolidated()).To(BeTrue(), "want consolidation skipped while nothing changes")

		pod := test.Pod(test.PodOptions{NodeName: node.Name})
		ExpectApplied(ctx, env.Client, pod)
		nothingToDo()
		Expect(emptiness.IsConsolidated()).To(BeTrue())

		env.Clock.Step(disruption.RevalidationPeriod)
		Expect(emptiness.IsConsolidated()).To(BeFalse(), "want consolidation revalidated after the period")
	})
	It("should wake on an offering's price change, count it for consolidation, and not on an unchanged publish", func() {
		nothingToDo()
		Expect(emptiness.IsConsolidated()).To(BeTrue())
		drain()

		// The provider rebuilds its instance types unchanged: the publish leaves every offering as it was.
		cloudProvider.SetInstanceTypes(lo.Map(cloudProvider.InstanceTypeList(), func(it *cloudprovider.InstanceType, _ int) *cloudprovider.InstanceType {
			return it.DeepCopy()
		}))
		Expect(drain()).To(BeFalse(), "want nothing for a publish that changes no offering")
		Expect(emptiness.IsConsolidated()).To(BeTrue())

		repriced := cloudProvider.InstanceTypeList()[0].DeepCopy()
		repriced.Offerings[0].Price /= 2
		cloudProvider.SetInstanceTypes(append([]*cloudprovider.InstanceType{repriced}, cloudProvider.InstanceTypeList()[1:]...))
		Expect(drain()).To(BeTrue(), "want a wake for the offering's price")
		Expect(emptiness.IsConsolidated()).To(BeFalse(), "want consolidation revalidated after the price change")
	})
	It("should not skip consolidation on a method the controller didn't register", func() {
		unregistered := disruption.NewEmptiness(disruption.MakeConsolidation(env.Clock, cs.NodeClaims, cs.Nodes, cs.Pods.Reader, cs.InstanceTypes, cs.NodePools, env.Overlay, prov, cloudProvider, recorder, queue), disruption.WithValidator(NopValidator{}))
		_, err := unregistered.ComputeCommands(ctx, map[string]int{})
		Expect(err).ToNot(HaveOccurred())
		Expect(unregistered.IsConsolidated()).To(BeFalse())
	})
	It("should wake once the cluster's counts read a launching NodeClaim as launched", func() {
		launching := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		launching.Status.ProviderID = ""
		ExpectApplied(ctx, env.Client, launching)
		Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())

		// Each wake records what NodeClaimsLaunched reads as it's enqueued: the pass it wakes reads no older counts.
		var wokeLaunched atomic.Bool
		observed := &observingQueue{TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]()),
			observe: func() { wokeLaunched.Store(wokeLaunched.Load() || cluster.NodeClaimsLaunched(cs.Cluster.Reader)) }}
		DeferCleanup(observed.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(controller.Wakes().Start(started, observed)).To(Succeed())
		Eventually(observed.Len).Should(BeNumerically(">", 0), "want the wakes the sources start with")
		Expect(wokeLaunched.Load()).To(BeFalse())

		launching.Status.ProviderID = test.RandomProviderID()
		ExpectApplied(ctx, env.Client, launching)
		Eventually(wokeLaunched.Load).Should(BeTrue(), "want a wake that reads the NodeClaims as launched, which ends the wait on NodeClaimsLaunched")
	})
	// The controller's own coalesced wakes, the source Register watches, so a controller that stops coalescing them
	// runs a pass per change and fails the bound.
	It("should run a bounded number of passes for a burst of 100 NodeClaim changes, and one after the last", func() {
		const period = disruption.WakePeriod
		coalesced := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(coalesced.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(controller.CoalescedWakes().Start(started, coalesced)).To(Succeed())
		// Each pass takes the request and is done with it at once, as a pass that finds nothing to do is.
		var passes, last atomic.Int64
		go func() {
			defer GinkgoRecover()
			for {
				req, shutdown := coalesced.Get()
				if shutdown {
					return
				}
				passes.Add(1)
				last.Store(time.Now().UnixNano())
				coalesced.Done(req)
			}
		}()
		Eventually(passes.Load).Should(BeNumerically(">", 0), "want the wakes the sources start with")
		time.Sleep(2 * period)

		start, before := time.Now(), passes.Load()
		var changed time.Time
		for i := range 100 {
			nodeClaim.Annotations = lo.Ternary(i%2 == 0, map[string]string{v1.DoNotDisruptAnnotationKey: "true"}, nil)
			changed = time.Now()
			ExpectApplied(ctx, env.Client, nodeClaim)
		}
		Eventually(func() int64 { return last.Load() }).WithTimeout(5*period).Should(BeNumerically(">", changed.UnixNano()), "want a pass after the last change")
		elapsed := time.Since(start)
		Expect(passes.Load()-before).To(BeNumerically("<=", int64(elapsed/period)+2), "want at most a pass a period over %s", elapsed)
	})
	It("should wake on a managed NodePool's spec changing, and count it", func() {
		nothingToDo()
		Expect(emptiness.IsConsolidated()).To(BeTrue())

		ExpectQuiet(wakes)
		nodePool.Spec.Template.Labels = map[string]string{"spec": "changed"}
		ExpectApplied(ctx, env.Client, nodePool)
		Eventually(drain).Should(BeTrue(), "want a wake for the NodePool's generation")
		Expect(emptiness.IsConsolidated()).To(BeFalse(), "want the spec change counted for consolidation")
	})
	It("should wake as a NodePool's NodeClass's instance types go pending and are published, and count it", func() {
		nothingToDo()
		Expect(emptiness.IsConsolidated()).To(BeTrue())
		ExpectQuiet(wakes)

		// The NodeClass's spec changes, and the provider hasn't answered the feed's ask about its new generation, so
		// the patch doesn't wait for a publish.
		release := cloudProvider.HoldInstanceTypes(nodePool.Spec.Template.Spec.NodeClassRef.Name)
		DeferCleanup(release)
		nodeClass := &testv1alpha1.TestNodeClass{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name}, nodeClass)).To(Succeed())
		stored := nodeClass.DeepCopy()
		nodeClass.Spec.Tags = map[string]string{"changed": test.RandomName()}
		Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		Eventually(func() nodeclass.FeedStatus { return instancetype.FeedStatus(cs.InstanceTypes, nodePool) }).Should(Equal(nodeclass.FeedPending))
		Eventually(drain).Should(BeTrue(), "want a wake for the NodeClass's generation")
		ExpectQuiet(wakes)
		Expect(emptiness.IsConsolidated()).To(BeFalse(), "want the change counted for consolidation")

		release()
		Eventually(func() nodeclass.FeedStatus { return instancetype.FeedStatus(cs.InstanceTypes, nodePool) }).Should(Equal(nodeclass.FeedPublished))
		Eventually(drain).Should(BeTrue(), "want a wake for the publish, which ends the wait on pending instance types")
	})
	It("should run at least every revalidation period", func() {
		Expect(ExpectSingletonReconciled(ctx, controller).RequeueAfter).To(Equal(disruption.RevalidationPeriod))
	})
})

// observingQueue calls observe on each Add, before it enqueues.
type observingQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	observe func()
}

func (q *observingQueue) Add(r reconcile.Request) {
	q.observe()
	q.TypedRateLimitingInterface.Add(r)
}
