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

package provisioning_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/virtualpods"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/metrics"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/utils/resources"

	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	cs            karpentercluster.State
	ctx           context.Context
	cloudProvider *fake.CloudProvider
	prov          *provisioning.Provisioner
	// provClock is the provisioner's view of env.Clock, which counts only what the provisioner waits on, not cluster
	// state's lapse and expiry timers.
	provClock       *test.ClockView
	predictionStore *prediction.Store
	env             *test.Environment
	instanceTypeMap map[string]*cloudprovider.InstanceType
)

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controllers/Provisioning")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
	predictionStore = prediction.NewStore(env.Overlay)
	provClock = test.NewClockView(env.Clock)
	instanceTypes := cloudProvider.InstanceTypeList()
	instanceTypeMap = map[string]*cloudprovider.InstanceType{}
	for _, it := range instanceTypes {
		instanceTypeMap[it.Name] = it
	}
})

var _ = BeforeEach(func() {
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider.Reset()
	*predictionStore = *prediction.NewStore(env.Overlay)

	// ensure any waiters on our clock are allowed to proceed before resetting our clock time
	for env.Clock.HasWaiters() {
		env.Clock.Step(1 * time.Minute)
	}
	env.Clock.SetTime(time.Now())
	clusterpod.SchedulingDecisionSeconds.Reset()
	pscheduling.DefaultTerminationGracePeriod = nil
	cs = NewClusterState(ctx, env, cloudProvider)
	// The NodeClass test.NodePool references, whose instance types the env-run instance type feed publishes.
	ExpectApplied(ctx, env.Client, test.DefaultNodeClass())
	prov = provisioning.NewProvisioner(env.Overlay, events.NewRecorder(&record.FakeRecorder{}), cloudProvider, cs.NodeClaims, cs.NodeClaimWriters, cs.Nodes.Reader, cs.Pods, cs.PodWriters, cs.Cluster.Reader, cs.DaemonSets.Reader, cs.InstanceTypes, cs.NodePools, cs.NodePoolWriters, cs.CapacityQuotas, cs.CapacityQuotaWriters, provClock, deviceallocation.NewDevices(), virtualpods.NewVirtualPodCache(env.Overlay), predictionStore, cs.Lookup, cs.PDBs.Reader, cs.CapacityBuffers.Reader, cs.ResourceSlices.Reader, cs.PVCs.Reader)
	ExpectRegistered(ctx, env, prov)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
	pscheduling.IgnoredPodCount.Set(0, nil)
})

var _ = Describe("Provisioning", func() {
	Context("Batcher", func() {
		It("should provision single pod if no other pod is received within the batch idle duration", func() {
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, test.NodePool(), pod)

			// Test the batcher behavior by using the existing ExpectProvisioned pattern
			// but with explicit timing control to verify batch idle duration behavior
			prov.Trigger(pod.UID)

			// Step the clock forward to exceed the batch idle duration
			// This should cause the batcher to complete and allow provisioning
			env.Clock.Step(11 * time.Second)

			// Use the standard provisioning expectation which handles the reconciliation
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			// Verify the pod was scheduled
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should not extend the timeout if we receive the same pod within the batch idle duration", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{
				BatchMaxDuration:  lo.ToPtr(10 * time.Second),
				BatchIdleDuration: lo.ToPtr(5 * time.Second),
			}))
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, test.NodePool(), pod)

			wg := sync.WaitGroup{}
			wg.Add(1)
			Expect(provClock.HasWaiters()).To(BeFalse())
			// The trigger that wakes the provisioner starts the batching window.
			prov.Trigger(pod.UID)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()

				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeTrue())

				// Step the clock by 3 seconds which is within the batch idle duration of 5s and then add the same pod again.
				env.Clock.Step(3 * time.Second)
				// We expect to have waiters on the env.Clock since this is still within the batch idle duration of 5s.
				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeTrue())
				prov.Trigger(pod.UID)

				time.Sleep(time.Second) // give the process time to iterate on the batching section

				// Step the clock again by 3s to just cross the batch idle duration. We should be able to get out of the
				// provisioning loop because the same pod will not cause the idle duration to reset.
				env.Clock.Step(3 * time.Second)
				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeFalse())
			}()
			ExpectSingletonReconciled(ctx, prov)
			wg.Wait()
		})
		It("should extend the timeout if we receive a new pod within the batch idle duration", func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{
				BatchMaxDuration:  lo.ToPtr(10 * time.Second),
				BatchIdleDuration: lo.ToPtr(5 * time.Second),
			}))
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, test.NodePool(), pod)

			pod2 := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, pod2)

			wg := sync.WaitGroup{}
			wg.Add(1)
			Expect(provClock.HasWaiters()).To(BeFalse())
			// The trigger that wakes the provisioner starts the batching window.
			prov.Trigger(pod.UID)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()

				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeTrue())

				// Step the clock by 3 seconds which is within the batch idle duration of 5s and then add a new pod
				env.Clock.Step(3 * time.Second)
				// We expect to have waiters on the env.Clock since this is still within the batch idle duration of 5s.
				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeTrue())
				prov.Trigger(pod2.UID)

				time.Sleep(time.Second) // give the process time to iterate on the batching section

				// Step the clock by 3s as we expect provisioning to not happen until another 5s because the
				// batch idle duration was reset due to a new pod being added.
				env.Clock.Step(3 * time.Second)
				Consistently(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeTrue())
				// Stepping the clock again by 3s. We should be able to get out of the
				// provisioning loop at this point (since we have exceeded the idle duration)
				env.Clock.Step(3 * time.Second)
				Eventually(func() bool { return provClock.HasWaiters() }, time.Second).Should(BeFalse())
			}()
			ExpectSingletonReconciled(ctx, prov)
			wg.Wait()
		})
	})
	It("should wait for a launching NodeClaim without requeueing, and provision once it launches without another trigger", func() {
		nodePool := test.NodePool()
		launching := test.NodeClaim()
		launching.Status.ProviderID = ""
		// The launching NodeClaim has no zone label, so the pod can't schedule to it and needs a NodeClaim of its own.
		pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}})
		ExpectApplied(ctx, env.Client, nodePool, launching, pod)
		Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())

		done := make(chan reconcile.Result, 2)
		DeferCleanup(func() {
			// Free a reconcile left waiting on the batcher.
			for provClock.HasWaiters() {
				env.Clock.Step(time.Minute)
			}
		})
		prov.Trigger(pod.UID)
		go func() {
			defer GinkgoRecover()
			done <- ExpectSingletonReconciled(ctx, prov)
		}()
		Eventually(provClock.HasWaiters, time.Second).Should(BeTrue())
		env.Clock.Step(11 * time.Second)
		var result reconcile.Result
		Eventually(done, 5*time.Second).Should(Receive(&result))
		Expect(result).To(Equal(reconcile.Result{}), "want the wait for the launch to end on a wake, not a requeue")
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))

		wakes := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(wakes.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(prov.Wakes().Start(started, wakes)).To(Succeed())
		Eventually(wakes.Len).Should(Equal(1), "want the NodeClaims the source starts with, as the singleton's one request")
		req, _ := wakes.Get()
		Expect(req).To(Equal(reconcile.Request{}))
		wakes.Done(req)

		launching.Status.ProviderID = test.RandomProviderID()
		ExpectApplied(ctx, env.Client, launching)
		Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
		Eventually(wakes.Len).Should(Equal(1), "want a wake for the launch")

		// The reconcile the launch wakes schedules the pods the wait held, with no trigger of its own.
		go func() {
			defer GinkgoRecover()
			done <- ExpectSingletonReconciled(ctx, prov)
		}()
		Eventually(done, 5*time.Second).Should(Receive())
		Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
	})
	// schedulingPasses counts the provisioner's scheduling simulations, which a pass that schedules adds to.
	schedulingPasses := func() uint64 {
		GinkgoHelper()
		m, ok := FindMetricWithLabelValues("karpenter_scheduler_scheduling_duration_seconds", map[string]string{"controller": "provisioner"})
		if !ok {
			return 0
		}
		return lo.FromPtr(m.Histogram.SampleCount)
	}
	Context("Triggers while awaiting a launch", func() {
		var launching *v1.NodeClaim
		// release launches the launching NodeClaim, which ends the wait.
		release := func() {
			GinkgoHelper()
			launching.Status.ProviderID = test.RandomProviderID()
			ExpectApplied(ctx, env.Client, launching)
			Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
		}
		BeforeEach(func() {
			launching = test.NodeClaim()
			launching.Status.ProviderID = ""
			// The launching NodeClaim has no zone label, so the pod can't schedule to it and needs a NodeClaim of its own.
			pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}})
			ExpectApplied(ctx, env.Client, test.NodePool(), launching, pod)
			Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())
			DeferCleanup(func() {
				// Free a reconcile left waiting on the batcher.
				for provClock.HasWaiters() {
					env.Clock.Step(time.Minute)
				}
			})

			// A pass batches the pod, then waits for the launch.
			prov.Trigger(pod.UID)
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				ExpectSingletonReconciled(ctx, prov)
			}()
			Eventually(provClock.HasWaiters, time.Second).Should(BeTrue())
			env.Clock.Step(11 * time.Second)
			Eventually(done, 5*time.Second).Should(BeClosed())
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
		})
		It("should drain a trigger armed while awaiting in the pass the launch wakes, leaving no batch for the next pass", func() {
			prov.Trigger(types.UID(test.RandomName()))
			release()
			before := schedulingPasses()
			ExpectSingletonReconciled(ctx, prov)
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
			Expect(schedulingPasses()).To(BeNumerically(">", before), "want the pass the launch wakes to schedule")
			before = schedulingPasses()

			// The next pass finds no trigger, so it returns without opening a batch window.
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				ExpectSingletonReconciled(ctx, prov)
			}()
			Eventually(done, time.Second).Should(BeClosed(), "want no batch window for a trigger the pass the launch woke covered")
			Expect(provClock.HasWaiters()).To(BeFalse())
			Expect(schedulingPasses()).To(Equal(before), "want the pass the launch woke to be the only one that schedules")
		})
		It("should schedule a pod created while awaiting in the pass the launch wakes", func() {
			pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "test-zone-2"}})
			ExpectApplied(ctx, env.Client, pod)
			prov.Trigger(pod.UID)
			release()

			ExpectSingletonReconciled(ctx, prov)
			nodeClaims := ExpectNodeClaims(ctx, env.Client)
			Expect(nodeClaims).To(HaveLen(3))
			Expect(lo.ContainsBy(nodeClaims, func(nc *v1.NodeClaim) bool {
				return lo.ContainsBy(nc.Spec.Requirements, func(r v1.NodeSelectorRequirementWithMinValues) bool {
					return r.Key == corev1.LabelTopologyZone && lo.Contains(r.Values, "test-zone-2")
				})
			})).To(BeTrue(), "want a NodeClaim for the pod created while awaiting")
		})
		It("should not wake on triggers while awaiting, and wake on one once the wait ends", func() {
			wakes := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(wakes.ShutDown)
			started, stop := context.WithCancel(ctx)
			DeferCleanup(stop)
			Expect(prov.Triggers().Start(started, wakes)).To(Succeed())

			// Each wake a trigger enqueues is a reconcile, which ends at once while awaiting.
			reconciles := 0
			for range 20 {
				prov.Trigger(types.UID(test.RandomName()))
				for deadline := time.Now().Add(50 * time.Millisecond); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
					if wakes.Len() > 0 {
						req, _ := wakes.Get()
						wakes.Done(req)
						reconciles++
						break
					}
				}
			}
			Expect(reconciles).To(BeZero(), "want the launch, not the triggers, to wake the provisioner while awaiting")

			release()
			ExpectSingletonReconciled(ctx, prov)
			prov.Trigger(types.UID(test.RandomName()))
			Eventually(wakes.Len).Should(Equal(1), "want a trigger to wake the provisioner once the wait ends")
		})
	})
	Context("Pass spacing", func() {
		var wakes workqueue.TypedRateLimitingInterface[reconcile.Request]
		var start time.Time
		// passes are the times, from the start, at which a pass that schedules ends.
		var passes []time.Duration
		BeforeEach(func() {
			wakes = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(wakes.ShutDown)
			started, stop := context.WithCancel(ctx)
			DeferCleanup(stop)
			Expect(prov.Triggers().Start(started, wakes)).To(Succeed())
			DeferCleanup(func() {
				// Free a reconcile left waiting on the batcher.
				for provClock.HasWaiters() {
					env.Clock.Step(time.Minute)
				}
			})
			ExpectApplied(ctx, env.Client, test.NodePool())
			start = env.Clock.Now()
			passes = nil
		})
		// at steps the clock to d after the start.
		at := func(d time.Duration) {
			GinkgoHelper()
			Expect(env.Clock.Since(start)).To(BeNumerically("<=", d))
			env.Clock.Step(d - env.Clock.Since(start))
		}
		// run runs the provisioner as its controller would, once if a trigger's wake or a launch woke it, stepping the
		// clock through any batch window the pass opens, and records when a pass that schedules ends.
		run := func(launched bool) {
			GinkgoHelper()
			woken := launched
			// A trigger's wake reaches the queue through the Source's goroutine.
			for deadline := time.Now().Add(100 * time.Millisecond); !woken && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				woken = wakes.Len() > 0
			}
			for wakes.Len() > 0 {
				req, _ := wakes.Get()
				wakes.Done(req)
			}
			if !woken {
				return
			}
			before := schedulingPasses()
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				ExpectSingletonReconciled(ctx, prov)
			}()
			for running := true; running; {
				select {
				case <-done:
					running = false
				case <-time.After(10 * time.Millisecond):
					if provClock.HasWaiters() {
						env.Clock.Step(100 * time.Millisecond)
					}
				}
			}
			if schedulingPasses() > before {
				passes = append(passes, env.Clock.Since(start))
			}
		}
		// trigger triggers the pods, as their pod controller does each time it reconciles them, then runs the provisioner.
		trigger := func(pods ...*corev1.Pod) {
			GinkgoHelper()
			for _, pod := range pods {
				prov.Trigger(pod.UID)
			}
			run(false)
		}
		// launch launches every launching NodeClaim, which wakes the provisioner, then runs it.
		launch := func() {
			GinkgoHelper()
			for _, nc := range ExpectNodeClaims(ctx, env.Client) {
				if nc.Status.ProviderID == "" {
					nc.Status.ProviderID = test.RandomProviderID()
					nc.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10"), corev1.ResourceMemory: resource.MustParse("10Gi"), corev1.ResourcePods: resource.MustParse("100")}
					nc.Status.Allocatable = nc.Status.Capacity
					// The launch resolves each requirement to a label, as the cloud provider's launch does.
					for _, r := range nc.Spec.Requirements {
						if r.Operator == corev1.NodeSelectorOpIn {
							nc.Labels[r.Key] = r.Values[0]
						}
					}
					ExpectApplied(ctx, env.Client, nc)
				}
			}
			Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
			run(true)
		}
		zonal := func(zone string) *corev1.Pod {
			return test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: zone}})
		}
		// first runs the pass that creates a NodeClaim for the pods, then the pass their requeue 10s later triggers,
		// which awaits its launch.
		first := func(pods ...*corev1.Pod) {
			GinkgoHelper()
			trigger(pods...)
			Expect(passes).To(Equal([]time.Duration{time.Second}), "want the first pass to end one idle duration after the trigger")
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
			Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())
			at(10 * time.Second)
			trigger(pods...)
			Expect(passes).To(HaveLen(1), "want the pass the requeue triggers to await the launch")
		}
		It("should not run a second pass for the requeues that follow the pass a launch wakes", func() {
			a1, a2, b := zonal("test-zone-1"), zonal("test-zone-1"), zonal("test-zone-2")
			ExpectApplied(ctx, env.Client, a1, a2)
			first(a1, a2)
			// A pod created while awaiting, which the pass the launch wakes creates a NodeClaim for.
			at(15 * time.Second)
			ExpectApplied(ctx, env.Client, b)
			trigger(b)
			// The pods' requeues 10s later straddle the launch, like a wave of many pods' requeues.
			at(19300 * time.Millisecond)
			trigger(a1)
			at(19500 * time.Millisecond)
			launch()
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
			Eventually(func() bool { return cluster.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())
			at(20 * time.Second)
			trigger(a2)
			at(24 * time.Second)
			launch()
			// b's requeue, 10s after its last, is a fresh trigger.
			at(25 * time.Second)
			trigger(b)
			Expect(passes).To(Equal([]time.Duration{time.Second, 19500 * time.Millisecond, 26 * time.Second}),
				"want the pass the launch wakes to cover the requeues that follow it, as the batch window it skipped would have")
		})
		It("should batch a pod created after the pass a launch wakes within the idle duration", func() {
			a := zonal("test-zone-1")
			ExpectApplied(ctx, env.Client, a)
			first(a)
			at(19500 * time.Millisecond)
			launch()
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
			at(20 * time.Second)
			c := zonal("test-zone-2")
			ExpectApplied(ctx, env.Client, c)
			trigger(a, c)
			Expect(passes).To(Equal([]time.Duration{time.Second, 19500 * time.Millisecond, 21 * time.Second}))
			Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(2))
		})
	})
	It("should return promptly from a long pass once its context is canceled", func() {
		// Many NodePools, all but one tainted against the pods, as a multi-tenant cluster has, each with many instance
		// types: a pass spends most of its time on the NodePools, before it schedules a pod.
		cloudProvider.SetInstanceTypes(fake.InstanceTypes(400))
		var objs []client.Object
		for i := range 500 {
			np := test.NodePool()
			if i > 0 {
				np.Spec.Template.Spec.Taints = []corev1.Taint{{Key: "tenant", Value: fmt.Sprint(i), Effect: corev1.TaintEffectNoSchedule}}
			}
			objs = append(objs, np)
		}
		for range 50 {
			objs = append(objs, test.UnschedulablePod())
		}
		ExpectApplied(ctx, env.Client, objs...)
		Eventually(func() int { return len(prov.GetPendingPods(ctx)) }).Should(Equal(50))

		start := time.Now()
		_, err := prov.Schedule(ctx)
		Expect(err).ToNot(HaveOccurred())
		full := time.Since(start)

		canceled, cancel := context.WithCancel(ctx)
		defer cancel()
		time.AfterFunc(full/10, cancel)
		start = time.Now()
		_, err = prov.Schedule(canceled)
		elapsed := time.Since(start)
		Expect(err).To(MatchError(context.Canceled))
		Expect(elapsed).To(BeNumerically("<", full/2), "want the pass canceled a tenth of the way in to return well before an uncanceled one, %s", full)
	})
	It("should run a bounded number of reconciles for a burst of 1000 instance type changes, and one after the last", func() {
		const period = provisioning.CapacityWakePeriod
		wakes := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(wakes.ShutDown)
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		Expect(prov.CapacityWakes().Start(started, wakes)).To(Succeed())
		// Each reconcile takes the request and is done with it at once, as one with no pod pending is.
		var reconciles, last atomic.Int64
		go func() {
			defer GinkgoRecover()
			for {
				req, shutdown := wakes.Get()
				if shutdown {
					return
				}
				reconciles.Add(1)
				last.Store(time.Now().UnixNano())
				wakes.Done(req)
			}
		}()
		Eventually(reconciles.Load).Should(BeNumerically(">", 0), "want the wakes the sources start with")
		time.Sleep(2 * period)

		// Ten republishes of 100 instance types, each changing every instance type's shape, as the feed publishes a
		// provider's refresh entry by entry.
		start, before := time.Now(), reconciles.Load()
		var changed time.Time
		for round := range 10 {
			instanceTypes := make([]*cloudprovider.InstanceType, 100)
			for i := range instanceTypes {
				instanceTypes[i] = fake.NewInstanceType(fmt.Sprintf("burst-%d", i), func(c *fake.InstanceTypeConfig) {
					c.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(fmt.Sprint(round + 1))}
				})
			}
			// The round's changes are published after this, and before the setter returns.
			changed = time.Now()
			cloudProvider.SetInstanceTypes(instanceTypes)
		}
		Eventually(last.Load).WithTimeout(5*period).Should(BeNumerically(">", changed.UnixNano()), "want a reconcile after the last change")
		elapsed := time.Since(start)
		Expect(elapsed).To(BeNumerically("<", 4*time.Second))
		Expect(reconciles.Load()-before).To(BeNumerically("<=", int64(elapsed/period)+2), "want at most a reconcile a period over %s", elapsed)
	})
	Context("NodeClass instance types", func() {
		// reconcile runs a pass of the provisioner, stepping the clock past the batch window a trigger opens.
		reconcileProvisioner := func() reconcile.Result {
			GinkgoHelper()
			done := make(chan reconcile.Result, 1)
			go func() {
				defer GinkgoRecover()
				done <- ExpectSingletonReconciled(ctx, prov)
			}()
			var result reconcile.Result
			Eventually(func(g Gomega) {
				if provClock.HasWaiters() {
					env.Clock.Step(11 * time.Second)
				}
				g.Expect(done).To(Receive(&result))
			}, 5*time.Second).Should(Succeed())
			return result
		}
		AfterEach(func() {
			for provClock.HasWaiters() {
				env.Clock.Step(time.Minute)
			}
		})
		It("should wait for a NodePool whose NodeClass's instance types are pending, and provision once the feed publishes them", func() {
			nodePool := test.NodePool()
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, nodePool, pod)
			Expect(instancetype.FeedStatus(cs.InstanceTypes, nodePool)).To(Equal(nodeclass.FeedPublished))

			// The NodeClass's spec changes, and the provider hasn't answered the feed's ask about its new generation, so
			// the patch doesn't wait for a publish.
			release := cloudProvider.HoldInstanceTypes(nodePool.Spec.Template.Spec.NodeClassRef.Name)
			DeferCleanup(release)
			nodeClass := &v1alpha1.TestNodeClass{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodePool.Spec.Template.Spec.NodeClassRef.Name}, nodeClass)).To(Succeed())
			stored := nodeClass.DeepCopy()
			nodeClass.Spec.Tags = map[string]string{"changed": test.RandomName()}
			Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
			Eventually(func() nodeclass.FeedStatus { return instancetype.FeedStatus(cs.InstanceTypes, nodePool) }).Should(Equal(nodeclass.FeedPending))

			prov.Trigger(pod.UID)
			Expect(reconcileProvisioner()).To(Equal(reconcile.Result{}), "want the wait for the instance types to end on a wake, not a requeue")
			Expect(ExpectNodeClaims(ctx, env.Client)).To(BeEmpty(), "want no decision while a NodePool's instance types are pending")

			wakes := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(wakes.ShutDown)
			started, stop := context.WithCancel(ctx)
			DeferCleanup(stop)
			Expect(prov.Wakes().Start(started, wakes)).To(Succeed())
			Eventually(wakes.Len).Should(Equal(1), "want the entries the sources start with, as the singleton's one request")
			req, _ := wakes.Get()
			wakes.Done(req)

			release()
			Eventually(func() nodeclass.FeedStatus { return instancetype.FeedStatus(cs.InstanceTypes, nodePool) }).Should(Equal(nodeclass.FeedPublished))
			Eventually(wakes.Len).Should(Equal(1), "want a wake for the publish")

			// The pass the publish wakes schedules the pod the wait held, with no trigger of its own.
			reconcileProvisioner()
			nodeClaims := ExpectNodeClaims(ctx, env.Client)
			Expect(nodeClaims).To(HaveLen(1))
			Expect(nodeClaims[0].Labels).To(HaveKeyWithValue(v1.NodePoolLabelKey, nodePool.Name))
		})
		DescribeTable("should skip a NodePool whose NodeClass's instance types failed, and provision on the others",
			func(fail func(name string)) {
				broken := test.NodeClass()
				fail(broken.Name)
				preferred := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: lo.ToPtr[int32](100), Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{
					NodeClassRef: &v1.NodeClassReference{Group: object.GVK(broken).Group, Kind: object.GVK(broken).Kind, Name: broken.Name},
				}}}})
				healthy := test.NodePool()
				pod := test.UnschedulablePod()
				ExpectApplied(ctx, env.Client, broken, preferred, healthy, pod)
				Expect(instancetype.FeedStatus(cs.InstanceTypes, preferred)).To(Equal(nodeclass.FeedFailed))
				Expect(instancetype.FeedStatus(cs.InstanceTypes, healthy)).To(Equal(nodeclass.FeedPublished))

				prov.Trigger(pod.UID)
				Expect(reconcileProvisioner()).To(Equal(reconcile.Result{}))
				nodeClaims := ExpectNodeClaims(ctx, env.Client)
				Expect(nodeClaims).To(HaveLen(1))
				Expect(nodeClaims[0].Labels).To(HaveKeyWithValue(v1.NodePoolLabelKey, healthy.Name))
			},
			Entry("when the provider fails", func(name string) { cloudProvider.SetErrorForNodeClass(name, fmt.Errorf("unavailable")) }),
			Entry("when the provider is behind the NodeClass's generation", func(name string) { cloudProvider.SetObservedGeneration(name, 0) }),
		)
	})
	It("should provision nodes", func() {
		ExpectApplied(ctx, env.Client, test.NodePool())
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ack(pod)
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())
		Expect(len(nodes.Items)).To(Equal(1))
		ExpectScheduled(ctx, env.Client, pod)
		ExpectMetricHistogramSampleCountValue("karpenter_pods_scheduling_decision_duration_seconds", 1, nil)
	})
	It("Should provision nodes for multiple pods", func() {
		ExpectApplied(ctx, env.Client, test.NodePool())
		pods := test.UnschedulablePods(test.PodOptions{}, 100)
		for _, pod := range pods {
			ExpectApplied(ctx, env.Client, pod)
		}
		ack(pods...)
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())
		Expect(len(nodes.Items)).ToNot(Equal(0))
		ExpectPodsScheduled(ctx, env.Client, pods...)
		ExpectMetricHistogramSampleCountValue("karpenter_pods_scheduling_decision_duration_seconds", 100, nil)
	})
	It("should expect nodeclaim terminationGracePeriod to be the global value when the nodepool terminationGracePeriod is not set", func() {
		nodePool := test.NodePool()
		pscheduling.DefaultTerminationGracePeriod = &metav1.Duration{Duration: 98 * time.Hour}
		ExpectApplied(ctx, env.Client, nodePool)
		pod := test.UnschedulablePod()
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		ExpectScheduled(ctx, env.Client, pod)
		nodeClaims := &v1.NodeClaimList{}
		Expect(env.Client.List(ctx, nodeClaims)).To(Succeed())
		Expect(len(nodeClaims.Items)).To(Equal(1))
		Expect(nodeClaims.Items[0].Spec.TerminationGracePeriod.Duration).To(BeNumerically("==", 98*time.Hour))
	})
	It("should expect nodeclaim terminationGracePeriod to be the nil when the nodepool terminationGracePeriod and global terminationGracePeriod is not set", func() {
		nodePool := test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
		pod := test.UnschedulablePod()
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		ExpectScheduled(ctx, env.Client, pod)
		nodeClaims := &v1.NodeClaimList{}
		Expect(env.Client.List(ctx, nodeClaims)).To(Succeed())
		Expect(len(nodeClaims.Items)).To(Equal(1))
		Expect(nodeClaims.Items[0].Spec.TerminationGracePeriod).To(BeNil())
	})
	It("should respect terminationGracePeriod value set on the nodePool over global terminationGracePeriod", func() {
		nodePool := test.NodePool()
		nodePool.Spec.Template.Spec.TerminationGracePeriod = &metav1.Duration{Duration: 223 * time.Hour}
		pscheduling.DefaultTerminationGracePeriod = &metav1.Duration{Duration: 47 * time.Hour}
		ExpectApplied(ctx, env.Client, nodePool)
		pod := test.UnschedulablePod()
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		ExpectScheduled(ctx, env.Client, pod)
		nodeClaims := &v1.NodeClaimList{}
		Expect(env.Client.List(ctx, nodeClaims)).To(Succeed())
		Expect(len(nodeClaims.Items)).To(Equal(1))
		Expect(nodeClaims.Items[0].Spec.TerminationGracePeriod.Duration).To(BeNumerically("==", 223*time.Hour))
	})
	It("should ignore NodePools that are deleting", func() {
		nodePool := test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectDeletionTimestampSet(ctx, env.Client, nodePool)
		pod := test.UnschedulablePod()
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())
		Expect(len(nodes.Items)).To(Equal(0))
		ExpectNotScheduled(ctx, env.Client, pod)
	})
	It("should mark pod as unschedulable if there are no valid nodepools", func() {
		nodePool := test.NodePool()
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectDeletionTimestampSet(ctx, env.Client, nodePool)
		pod := test.UnschedulablePod()
		ExpectApplied(ctx, env.Client, pod)
		ack(pod)
		nn := client.ObjectKeyFromObject(pod)
		// Provisioning should fail here since there are no valid nodePools to schedule the pod
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		ExpectNotScheduled(ctx, env.Client, pod)
		Expect(PodSchedulingOf(cs.Pods, nn).SchedulableAt.IsZero()).To(BeTrue())
		Expect(PodSchedulingOf(cs.Pods, nn).DecidedAt.IsZero()).To(BeFalse())
		ExpectMetricHistogramSampleCountValue("karpenter_pods_scheduling_decision_duration_seconds", 1, nil)
	})
	It("should provision nodes for pods with supported node selectors", func() {
		nodePool := test.NodePool()
		schedulable := []*corev1.Pod{
			// Constrained by nodepool
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}),
			// Constrained by zone
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "test-zone-1"}}),
			// Constrained by instanceType
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelInstanceTypeStable: "default-instance-type"}}),
			// Constrained by architecture
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelArchStable: "arm64"}}),
			// Constrained by operatingSystem
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelOSStable: string(corev1.Linux)}}),
		}
		unschedulable := []*corev1.Pod{
			// Ignored, matches another nodepool
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: "unknown"}}),
			// Ignored, invalid zone
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelTopologyZone: "unknown"}}),
			// Ignored, invalid instance type
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelInstanceTypeStable: "unknown"}}),
			// Ignored, invalid architecture
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelArchStable: "unknown"}}),
			// Ignored, invalid operating system
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{corev1.LabelOSStable: "unknown"}}),
			// Ignored, invalid capacity type
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{v1.CapacityTypeLabelKey: "unknown"}}),
			// Ignored, label selector does not match
			test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{"foo": "bar"}}),
		}
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, schedulable...)
		for _, pod := range schedulable {
			ExpectScheduled(ctx, env.Client, pod)
		}
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, unschedulable...)
		for _, pod := range unschedulable {
			ExpectNotScheduled(ctx, env.Client, pod)
		}
	})
	It("should provision nodes for pods with supported node affinities", func() {
		nodePool := test.NodePool()
		schedulable := []*corev1.Pod{
			// Constrained by nodepool
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: v1.NodePoolLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{nodePool.Name}}}}),
			// Constrained by zone
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"}}}}),
			// Constrained by instanceType
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"default-instance-type"}}}}),
			// Constrained by architecture
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"arm64"}}}}),
			// Constrained by operatingSystem
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelOSStable, Operator: corev1.NodeSelectorOpIn, Values: []string{string(corev1.Linux)}}}}),
		}
		unschedulable := []*corev1.Pod{
			// Ignored, matches another nodepool
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: v1.NodePoolLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, invalid zone
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, invalid instance type
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, invalid architecture
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, invalid operating system
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: corev1.LabelOSStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, invalid capacity type
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: v1.CapacityTypeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"unknown"}}}}),
			// Ignored, label selector does not match
			test.UnschedulablePod(test.PodOptions{NodeRequirements: []corev1.NodeSelectorRequirement{{Key: "foo", Operator: corev1.NodeSelectorOpIn, Values: []string{"bar"}}}}),
		}
		ExpectApplied(ctx, env.Client, nodePool)
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, schedulable...)
		for _, pod := range schedulable {
			ExpectScheduled(ctx, env.Client, pod)
		}
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, unschedulable...)
		for _, pod := range unschedulable {
			ExpectNotScheduled(ctx, env.Client, pod)
		}
	})
	It("should provision nodes for accelerators", func() {
		ExpectApplied(ctx, env.Client, test.NodePool())
		pods := []*corev1.Pod{
			test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Limits: corev1.ResourceList{fake.ResourceGPUVendorA: resource.MustParse("1")}},
			}),
			test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Limits: corev1.ResourceList{fake.ResourceGPUVendorB: resource.MustParse("1")}},
			}),
		}
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
		for _, pod := range pods {
			ExpectScheduled(ctx, env.Client, pod)
		}
	})
	It("should provision multiple nodes when maxPods is set", func() {
		// Kubelet is actually not observed here, the scheduler is relying on the
		// pods resource value which is statically set in the fake cloudprovider
		ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Template: v1.NodeClaimTemplate{
					Spec: v1.NodeClaimTemplateSpec{
						Requirements: []v1.NodeSelectorRequirementWithMinValues{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"single-pod-instance-type"},
							},
						},
					},
				},
			},
		}))
		pods := []*corev1.Pod{
			test.UnschedulablePod(), test.UnschedulablePod(), test.UnschedulablePod(),
		}
		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())
		Expect(len(nodes.Items)).To(Equal(3))
		for _, pod := range pods {
			ExpectScheduled(ctx, env.Client, pod)
		}
	})
	It("should not use a different NodePool hash on the NodeClaim if the NodePool changes during scheduling", func() {
		// This test was added since we were generating the NodeClaim's NodePool hash from a NodePool that was re-retrieved
		// after scheduling had been completed. This could have resulted in the hash not accurately reflecting the actual NodePool
		// state that it was generated from

		nodePool := test.NodePool()
		pod := test.UnschedulablePod()
		hash := nodePool.Hash()
		ExpectApplied(ctx, env.Client, nodePool, pod)

		results, err := prov.Schedule(ctx)
		Expect(err).ToNot(HaveOccurred())

		Expect(results.NewNodeClaims).To(HaveLen(1))
		Expect(results.NewNodeClaims[0].ToNodeClaim().Annotations).To(HaveKeyWithValue(v1.NodePoolHashAnnotationKey, hash))

		nodePool.Spec.Template.Labels = lo.Assign(nodePool.Spec.Template.Labels, map[string]string{
			"new-label": "new-value",
		})
		Expect(nodePool.Hash()).ToNot(Equal(hash))
		ExpectApplied(ctx, env.Client, nodePool) // apply the changed NodePool but expect no change in the hash on the NodeClaim

		nodeClaims, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
		Expect(err).ToNot(HaveOccurred())
		Expect(nodeClaims).To(HaveLen(1))

		nodeClaim := &v1.NodeClaim{}
		Expect(env.Client.Get(ctx, types.NamespacedName{Name: nodeClaims[0]}, nodeClaim)).To(Succeed())
		Expect(PodSchedulingOf(cs.Pods, client.ObjectKeyFromObject(pod)).NodeClaim).To(BeEquivalentTo(nodeClaim.Name))

		Expect(nodeClaim.Annotations).To(HaveKeyWithValue(v1.NodePoolHashAnnotationKey, hash))
	})
	It("should schedule all pods on one inflight node when node is in deleting state", func() {
		nodePool := test.NodePool()
		its := cloudProvider.InstanceTypesForNodePool(nodePool)
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: its[0].Name,
				},
				Finalizers: []string{v1.TerminationFinalizer},
			},
		},
		)
		ExpectApplied(ctx, env.Client, node, nodePool)

		// Schedule 3 pods to the node that currently exists
		for range 3 {
			pod := test.UnschedulablePod()
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
		}

		// Node shouldn't fully delete since it has a finalizer
		Expect(env.Client.Delete(ctx, node)).To(Succeed())

		// Provision without a binding since some pods will already be bound
		// Should all schedule to the new node, ignoring the old node
		bindings := ExpectProvisionedNoBinding(ctx, env.Client, cloudProvider, prov, test.UnschedulablePod(), test.UnschedulablePod())
		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())
		Expect(len(nodes.Items)).To(Equal(2))

		// Scheduler should attempt to schedule all the pods to the new node
		for _, n := range bindings.Bindings {
			Expect(n.Node.Name).ToNot(Equal(node.Name))
		}
	})
	It("should schedule based on the max resource requests of containers and initContainers with sidecar containers when initcontainer comes first", func() {
		if env.Version.Minor() < 29 {
			Skip("Native Sidecar containers is only on by default starting in K8s version >= 1.29.x")
		}

		ExpectApplied(ctx, env.Client, test.NodePool())

		// Add three instance types, one that's what we want, one that's slightly smaller, one that's slightly bigger.
		// If we miscalculate resources, we'll schedule to the smaller instance type rather than the larger one
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 10)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 4)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 11)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 5)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 12)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 6)),
		}))

		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
			},
			InitContainers: []corev1.Container{
				{
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10"), corev1.ResourceMemory: resource.MustParse("4Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10"), corev1.ResourceMemory: resource.MustParse("4Gi")},
					},
				},
				{
					RestartPolicy: lo.ToPtr(corev1.ContainerRestartPolicyAlways),
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
					},
				},
			},
		})

		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		node := ExpectScheduled(ctx, env.Client, pod)
		ExpectResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("11"),
			corev1.ResourceMemory: resource.MustParse("5Gi"),
		}, node.Status.Capacity)
	})
	It("should schedule based on the max resource requests of containers and initContainers with sidecar containers when sidecar container comes first and init container resources are smaller than container resources", func() {
		if env.Version.Minor() < 29 {
			Skip("Native Sidecar containers is only on by default starting in K8s version >= 1.29.x")
		}

		ExpectApplied(ctx, env.Client, test.NodePool())

		// Add three instance types, one that's what we want, one that's slightly smaller, one that's slightly bigger.
		// If we miscalculate resources, we'll schedule to the smaller instance type rather than the larger one
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 10)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 4)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 11)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 5)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 12)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 6)),
		}))

		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
			},
			InitContainers: []corev1.Container{
				{
					RestartPolicy: lo.ToPtr(corev1.ContainerRestartPolicyAlways),
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
					},
				},
				{
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
					},
				},
			},
		})

		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		node := ExpectScheduled(ctx, env.Client, pod)
		ExpectResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("11"),
			corev1.ResourceMemory: resource.MustParse("5Gi"),
		}, node.Status.Capacity)
	})
	It("should schedule based on the max resource requests of containers and initContainers with sidecar containers when sidecar container comes first and init container resources are bigger than container resources", func() {
		if env.Version.Minor() < 29 {
			Skip("Native Sidecar containers is only on by default starting in K8s version >= 1.29.x")
		}

		ExpectApplied(ctx, env.Client, test.NodePool())

		// Add three instance types, one that's what we want, one that's slightly smaller, one that's slightly bigger.
		// If we miscalculate resources, we'll schedule to the smaller instance type rather than the larger one
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 10)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 4)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 11)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 5)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 12)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 6)),
		}))

		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
			},
			InitContainers: []corev1.Container{
				{
					RestartPolicy: lo.ToPtr(corev1.ContainerRestartPolicyAlways),
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4.9"), corev1.ResourceMemory: resource.MustParse("2.9Gi")},
					},
				},
				{
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
					},
				},
			},
		})

		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		node := ExpectScheduled(ctx, env.Client, pod)
		ExpectResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("11"),
			corev1.ResourceMemory: resource.MustParse("5Gi"),
		}, node.Status.Capacity)
	})
	It("should schedule based on the pod level resources requests", func() {
		if env.Version.Minor() < 34 {
			Skip("Pod level resources is only on by default starting in K8s version >= 1.34.x")
		}

		ExpectApplied(ctx, env.Client, test.NodePool())

		// Add three instance types, one that's what we want, one that's slightly smaller, one that's slightly bigger.
		// If we miscalculate resources, we'll schedule to the smaller instance type rather than the larger one
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 10)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 4)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 11)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 5)),
		}))
		cloudProvider.SetInstanceTypes(AddInstanceResources(cloudProvider.InstanceTypeList(), corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", 12)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", 6)),
		}))

		pod := test.UnschedulablePod(test.PodOptions{
			PodResourceRequirements: corev1.ResourceRequirements{
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10"), corev1.ResourceMemory: resource.MustParse("4Gi")},
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("9.9"), corev1.ResourceMemory: resource.MustParse("3.9Gi")},
			},
			ResourceRequirements: corev1.ResourceRequirements{
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")},
			},
			InitContainers: []corev1.Container{
				{
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("2Gi")},
					},
				},
				{
					RestartPolicy: lo.ToPtr(corev1.ContainerRestartPolicyAlways),
					Resources: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("2Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("2Gi")},
					},
				},
			},
		})

		ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
		node := ExpectScheduled(ctx, env.Client, pod)
		ExpectResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("10"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		}, node.Status.Capacity)
	})

	Context("Existing nodes", func() {
		It("should skip a node whose Node was recreated until its NodeClaim's link catches up", func() {
			nodePool := test.NodePool()
			nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name},
			}})
			ExpectApplied(ctx, env.Client, nodePool, nodeClaim, node)
			ExpectMakeNodesAndNodeClaimsInitialized(ctx, env.Client, env.Clock, []*corev1.Node{node}, []*v1.NodeClaim{nodeClaim})
			Eventually(func(g Gomega) {
				active, _ := prov.ExistingNodes()
				g.Expect(lo.Map(active, func(v nodeclaim.NodeView, _ int) string { return v.NodeName() })).To(ConsistOf(node.Name))
			}).Should(Succeed())

			// The NodeClaim store stops following the Nodes, so its entry keeps linking the Node as it was, while the
			// Node store moves on: a view reads the two from two commits, as it does between a Node's commit and its
			// NodeClaim's link's.
			cs.NodeClaims.Close()
			ExpectDeleted(ctx, env.Client, node)
			recreated := node.DeepCopy()
			recreated.UID, recreated.ResourceVersion = "", ""
			ExpectApplied(ctx, env.Client, recreated)
			Eventually(func(g Gomega) {
				e, ok := cs.Nodes.Get(node.Name)
				g.Expect(ok).To(BeTrue())
				g.Expect(e.Object.UID).ToNot(Equal(node.UID))
			}).Should(Succeed())

			active, deleting := prov.ExistingNodes()
			Expect(active).To(BeEmpty(), "the recreated Node's capacity would read free")
			Expect(deleting).To(BeEmpty())
			e, _ := cs.NodeClaims.Get(nodeClaim.Name)
			view := nodeclaim.ViewOfNodeClaim(e, cs.Nodes.Reader)
			Expect(view.Relinking()).To(BeTrue())
			Expect(view.Node()).To(BeNil(), "it reads as in flight")
		})
	})
	Context("Resource Limits", func() {
		It("should not schedule when limits are exceeded", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("20")}),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			ExpectApplied(ctx, env.Client, test.NodeClaim(v1.NodeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						v1.NodePoolLabelKey: nodePool.Name,
					},
				},
				Status: v1.NodeClaimStatus{
					Capacity: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("100"),
					},
				},
			}))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule if limits would be met", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}),
				},
			}))
			pod := test.UnschedulablePod(
				test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						// requires a 2 CPU node, but leaves room for overhead
						corev1.ResourceCPU: resource.MustParse("1.75"),
					},
				}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// A 2 CPU node can be launched
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should partially schedule if limits would be exceeded", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}),
				},
			}))

			// prevent these pods from scheduling on the same node
			opts := test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "foo"},
				},
				PodAntiRequirements: []corev1.PodAffinityTerm{
					{
						TopologyKey: corev1.LabelHostname,
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{
								"app": "foo",
							},
						},
					},
				},
				ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("1.5"),
					},
				},
			}
			pods := []*corev1.Pod{
				test.UnschedulablePod(opts),
				test.UnschedulablePod(opts),
			}
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
			scheduledPodCount := 0
			unscheduledPodCount := 0
			pod0 := ExpectPodExists(ctx, env.Client, pods[0].Name, pods[0].Namespace)
			pod1 := ExpectPodExists(ctx, env.Client, pods[1].Name, pods[1].Namespace)
			if pod0.Spec.NodeName == "" {
				unscheduledPodCount++
			} else {
				scheduledPodCount++
			}
			if pod1.Spec.NodeName == "" {
				unscheduledPodCount++
			} else {
				scheduledPodCount++
			}
			Expect(scheduledPodCount).To(Equal(1))
			Expect(unscheduledPodCount).To(Equal(1))
		})
		It("should not schedule if limits would be exceeded", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}),
				},
			}))
			pod := test.UnschedulablePod(
				test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("2.1"),
					},
				}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule if limits would be exceeded (GPU)", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourcePods: resource.MustParse("1")}),
				},
			}))
			pod := test.UnschedulablePod(
				test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						fake.ResourceGPUVendorA: resource.MustParse("1"),
					},
				}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// only available instance type has 2 GPUs which would exceed the limit
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule to a nodepool after a scheduling round if limits would be exceeded", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}),
				},
			}))
			pod := test.UnschedulablePod(
				test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						// requires a 2 CPU node, but leaves room for overhead
						corev1.ResourceCPU: resource.MustParse("1.75"),
					},
				}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// A 2 CPU node can be launched
			ExpectScheduled(ctx, env.Client, pod)

			// This pod requests over the existing limit (would add to 3.5 CPUs) so this should fail
			pod = test.UnschedulablePod(
				test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						// requires a 2 CPU node, but leaves room for overhead
						corev1.ResourceCPU: resource.MustParse("1.75"),
					},
				}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		Context("NodeClaims that haven't launched", func() {
			var nodePool *v1.NodePool
			var pod func() *corev1.Pod
			BeforeEach(func() {
				nodePool = test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}),
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				pod = func() *corev1.Pod {
					// requires a 2 CPU node, so a second one would exceed the limit
					return test.UnschedulablePod(test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.75")},
					}})
				}
			})
			It("should plan around what is permitted for them", func() {
				results := ExpectProvisionedResults(ctx, env.Client, prov, pod())
				Expect(results.NewNodeClaims).To(HaveLen(1))
				_, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
				Expect(err).ToNot(HaveOccurred())

				// The NodeClaim hasn't launched, so no node counts its capacity, but its reservation does.
				results = ExpectProvisionedResults(ctx, env.Client, prov, pod())
				Expect(results.NewNodeClaims).To(BeEmpty())
			})
			It("should refuse to create a NodeClaim that two solves both planned within the limit", func() {
				first := ExpectProvisionedResults(ctx, env.Client, prov, pod())
				second := ExpectProvisionedResults(ctx, env.Client, prov, pod())
				Expect(first.NewNodeClaims).To(HaveLen(1))
				Expect(second.NewNodeClaims).To(HaveLen(1))

				_, err := prov.CreateNodeClaims(ctx, first.NewNodeClaims)
				Expect(err).ToNot(HaveOccurred())
				_, err = prov.CreateNodeClaims(ctx, second.NewNodeClaims)
				Expect(err).To(HaveOccurred())
				Expect(ExpectNodeClaims(ctx, env.Client)).To(HaveLen(1))
				// The refused NodeClaim's reservation is released, and the created one's still holds in its place until it
				// launches: Usage counts its most capacity and one node, once.
				fields := statetest.DerivedOf(cs.NodePools.Reader, nodePool.Name)
				Expect(nodepool.Permitted(cs.NodePools.Reader, nodePool.Name)).To(HaveKey(corev1.ResourceCPU))
				Expect(fields.Usage.Resources[resources.Node]).To(BeComparableTo(resource.MustParse("1")))
				// Without permits, the unlaunched NodeClaim counts nothing.
				without, _ := cs.NodePools.Get(nodePool.Name, state.WithoutPermits())
				Expect(without.Derived.Usage.Resources).ToNot(HaveKey(resources.Node))
			})
			It("should count a NodeClaim's launched capacity in place of its reservation once it launches", func() {
				results := ExpectProvisionedResults(ctx, env.Client, prov, pod())
				names, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
				Expect(err).ToNot(HaveOccurred())
				nodeClaim := ExpectExists(ctx, env.Client, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: names[0]}})
				nodeClaim.Status.ProviderID = test.RandomProviderID()
				nodeClaim.Status.Capacity = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
				ExpectApplied(ctx, env.Client, nodeClaim)

				Eventually(func(g Gomega) {
					fields := statetest.DerivedOf(cs.NodePools.Reader, nodePool.Name)
					g.Expect(fields.Usage.Resources[corev1.ResourceCPU]).To(BeComparableTo(resource.MustParse("2")))
					g.Expect(nodepool.Permitted(cs.NodePools.Reader, nodePool.Name)).To(BeEmpty())
				}).Should(Succeed())
			})
		})
		It("should not schedule if limits would be exceeded (node)", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Limits: v1.Limits(corev1.ResourceList{resources.Node: resource.MustParse("2")}),
				},
			}))
			// prevent these pods from scheduling on the same node
			opts := test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "foo"},
				},
				PodAntiRequirements: []corev1.PodAffinityTerm{
					{
						TopologyKey: corev1.LabelHostname,
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{
								"app": "foo",
							},
						},
					},
				},
				ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("1.5"),
					},
				},
			}
			pod := test.UnschedulablePod(opts)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// A node can be launched
			ExpectScheduled(ctx, env.Client, pod)

			pod = test.UnschedulablePod(opts)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// A second node can be launched
			ExpectScheduled(ctx, env.Client, pod)

			// This pod should not be scheduled since it would require a third provisioned node, but the limit would be exceeded
			pod = test.UnschedulablePod(opts)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
	})
	Context("Daemonsets", func() {
		It("should account for daemonsets", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should account for daemonset hostports", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
					HostPorts:            []int32{8080},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
					HostPorts:            []int32{8080},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// Expect that the host port will be blocked by a compatible daemonset
			ExpectNotScheduled(ctx, env.Client, pod)
			Expect(ExpectNodes(ctx, env.Client)).To(HaveLen(0))
		})
		It("should account for daemonsets (with startup taint)", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							StartupTaints: []corev1.Taint{{Key: "foo.com/taint", Effect: corev1.TaintEffectNoSchedule}},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should not schedule if daemonset overhead is too large", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("10000Gi")}},
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should account for overhead using daemonset pod spec instead of daemonset spec", func() {
			nodePool := test.NodePool()
			// Create a daemonset with large resource requests
			daemonset := test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
				}},
			)
			ExpectApplied(ctx, env.Client, nodePool, daemonset)
			// Create the actual daemonSet pod with lower resource requests and expect to use the pod
			daemonsetPod := test.UnschedulablePod(
				test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion:         "apps/v1",
								Kind:               "DaemonSet",
								Name:               daemonset.Name,
								UID:                daemonset.UID,
								Controller:         new(true),
								BlockOwnerDeletion: new(true),
							},
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				})
			ExpectApplied(ctx, env.Client, nodePool, daemonsetPod)
			pod := test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				NodeSelector:         map[string]string{v1.NodePoolLabelKey: nodePool.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We expect a smaller instance since the daemonset pod is smaller then daemonset spec
			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should not schedule if resource requests are not defined and limits (requests) are too large", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("10000Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule based on the max resource requests of containers and initContainers", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("1Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
					InitContainers: []corev1.Container{
						{
							Resources: corev1.ResourceRequirements{
								Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("3Gi")},
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")},
							},
						},
					},
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should not schedule if combined max resources are too large for any node", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{
						Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("1Gi")},
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
					InitContainers: []corev1.Container{
						{
							Resources: corev1.ResourceRequirements{
								Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("10000Gi")},
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
							},
						},
					},
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule if initContainer resources are too large", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					InitContainers: []corev1.Container{
						{
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10000"), corev1.ResourceMemory: resource.MustParse("10000Gi")},
							},
						},
					},
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should be able to schedule pods if resource requests and limits are not defined", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should ignore daemonsets without matching tolerations", func() {
			ExpectApplied(ctx, env.Client,
				test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Taints: []corev1.Taint{{Key: "foo", Value: "bar", Effect: corev1.TaintEffectNoSchedule}},
							},
						},
					},
				}),
				test.DaemonSet(
					test.DaemonSetOptions{PodOptions: test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
					}},
				))
			pod := test.UnschedulablePod(
				test.PodOptions{
					Tolerations:          []corev1.Toleration{{Operator: corev1.TolerationOperator(corev1.NodeSelectorOpExists)}},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("2")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("2Gi")))
		})
		It("should ignore daemonsets with an invalid selector", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					NodeSelector:         map[string]string{"node": "invalid"},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("2")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("2Gi")))
		})
		It("should ignore daemonsets when no instance types meet the daemonset requirements", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"non-existent-instance-type"}}},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("2")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("2Gi")))
		})
		It("should account for daemonsets with a custom label nodeSelector that matches the nodepool", func() {
			ExpectApplied(ctx, env.Client,
				test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							ObjectMeta: v1.ObjectMeta{Labels: map[string]string{"purpose": "monitoring"}},
						},
					},
				}),
				test.DaemonSet(
					test.DaemonSetOptions{PodOptions: test.PodOptions{
						NodeSelector:         map[string]string{"purpose": "monitoring"},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
					}},
				))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should filter out daemonsets based on instance type requirements", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(),
				test.DaemonSet(
					test.DaemonSetOptions{PodOptions: test.PodOptions{
						NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: fake.LabelInstanceSize, Operator: corev1.NodeSelectorOpIn, Values: []string{"small"}}},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
					}},
				),
				test.DaemonSet(
					test.DaemonSetOptions{PodOptions: test.PodOptions{
						NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: fake.LabelInstanceSize, Operator: corev1.NodeSelectorOpIn, Values: []string{"large"}}},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}},
					}},
				),
			)
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should account daemonsets with NotIn operator and unspecified key", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: "foo", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"bar"}}},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-2"}}},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should remove daemonset node hostname affinity when considering daemonset schedulability", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						ObjectMeta: v1.ObjectMeta{
							Labels: map[string]string{
								"foo": "bar",
							},
						},
					},
				},
			})
			// When simulating the Daemon pod, we should use the pod representation for resource requests but remove the overridden
			// hostname affinity and replace it with the daemonset representation
			daemonset := test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					NodeRequirements: []corev1.NodeSelectorRequirement{
						{
							Key:      "foo",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"bar"},
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
				}},
			)
			ExpectApplied(ctx, env.Client, nodePool, daemonset)
			daemonsetPod := test.UnschedulablePod(
				test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion:         "apps/v1",
								Kind:               "DaemonSet",
								Name:               daemonset.Name,
								UID:                daemonset.UID,
								Controller:         new(true),
								BlockOwnerDeletion: new(true),
							},
						},
					},
					NodeRequirements: []corev1.NodeSelectorRequirement{
						{
							Key:      metav1.ObjectNameField,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"node-name"},
						},
					},
					// We specifically make this different from the actual DaemonSet requests to mock a LimitRange overriding pod
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				})
			ExpectApplied(ctx, env.Client, daemonsetPod)

			// Deploy pod
			pod := test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				NodeSelector: map[string]string{
					"foo": "bar",
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, pod)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should consider a daemonset schedulable with multiple node affinity terms", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						ObjectMeta: v1.ObjectMeta{
							Labels: map[string]string{
								"foo": "bar",
							},
						},
					},
				},
			})
			daemonSet := test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			)
			// Create a DaemonSet that has the second term that matches this NodePool
			daemonSet.Spec.Template.Spec.Affinity = &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{
								MatchExpressions: []corev1.NodeSelectorRequirement{
									{
										Key:      "foo",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"voo"},
									},
								},
							},
							{
								MatchExpressions: []corev1.NodeSelectorRequirement{
									{
										Key:      "foo",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"bar"},
									},
								},
							},
						},
					},
				},
			}
			ExpectApplied(ctx, env.Client, daemonSet, nodePool)
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should consider a daemonset schedulable with an incompatible node affinity preference", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					NodePreferences: []corev1.NodeSelectorRequirement{
						{
							Key:      "node",
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"invalid"},
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should consider a daemonset schedulable with a PreferNoSchedule taint", func() {
			ExpectApplied(ctx, env.Client,
				test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Taints: []corev1.Taint{
									{
										Key:    "test",
										Effect: corev1.TaintEffectPreferNoSchedule,
									},
								},
							},
						},
					},
				}),
				test.DaemonSet(
					test.DaemonSetOptions{PodOptions: test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
					}},
				),
			)
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			// We have multiple instance types that we can launch, one with 2Gi and one with 4Gi
			// If we launch with 2Gi, this means the Daemon pod was not respected
			// If we launch with 4Gi, this means the Daemon pod was respected
			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
		It("should not account for daemonset hostports when daemonset would not schedule on selected node", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: fake.LabelInstanceSize, Operator: corev1.NodeSelectorOpIn, Values: []string{"large"}}},
					HostPorts:            []int32{8080},
				}},
			))
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}},
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: fake.LabelInstanceSize, Operator: corev1.NodeSelectorOpIn, Values: []string{"small"}}},
					HostPorts:            []int32{8081},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
					NodeRequirements:     []corev1.NodeSelectorRequirement{{Key: fake.LabelInstanceSize, Operator: corev1.NodeSelectorOpIn, Values: []string{"small"}}},
					HostPorts:            []int32{8080},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)

			allocatable := instanceTypeMap[node.Labels[corev1.LabelInstanceTypeStable]].Capacity
			Expect(node.Labels[fake.LabelInstanceSize]).To(Equal("small"))
			Expect(*allocatable.Cpu()).To(Equal(resource.MustParse("4")))
			Expect(*allocatable.Memory()).To(Equal(resource.MustParse("4Gi")))
		})
	})
	Context("Annotations", func() {
		It("should annotate nodes", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						ObjectMeta: v1.ObjectMeta{
							Annotations: map[string]string{v1.DoNotDisruptAnnotationKey: "true"},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Annotations).To(HaveKeyWithValue(v1.DoNotDisruptAnnotationKey, "true"))
		})
	})
	Context("Labels", func() {
		It("should label nodes", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						ObjectMeta: v1.ObjectMeta{
							Labels: map[string]string{"test-key-1": "test-value-1"},
						},
						Spec: v1.NodeClaimTemplateSpec{
							Requirements: []v1.NodeSelectorRequirementWithMinValues{
								{Key: "test-key-2", Operator: corev1.NodeSelectorOpIn, Values: []string{"test-value-2"}},
								{Key: "test-key-3", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"test-value-3"}},
								{Key: "test-key-4", Operator: corev1.NodeSelectorOpLt, Values: []string{"4"}},
								{Key: "test-key-5", Operator: corev1.NodeSelectorOpGt, Values: []string{"5"}},
								{Key: "test-key-6", Operator: corev1.NodeSelectorOpExists},
								{Key: "test-key-7", Operator: corev1.NodeSelectorOpDoesNotExist},
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(v1.NodePoolLabelKey, nodePool.Name))
			Expect(node.Labels).To(HaveKeyWithValue("test-key-1", "test-value-1"))
			Expect(node.Labels).To(HaveKeyWithValue("test-key-2", "test-value-2"))
			Expect(node.Labels).To(And(HaveKey("test-key-3"), Not(HaveValue(Equal("test-value-3")))))
			Expect(node.Labels).To(And(HaveKey("test-key-4"), Not(HaveValue(Equal("test-value-4")))))
			Expect(node.Labels).To(And(HaveKey("test-key-5"), Not(HaveValue(Equal("test-value-5")))))
			Expect(node.Labels).To(HaveKey("test-key-6"))
			Expect(node.Labels).ToNot(HaveKey("test-key-7"))
		})
		It("should label nodes with labels in the kubernetes domains", func() {
			for _, domain := range []string{"kubernetes.io", "k8s.io"} {
				nodePool := test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							ObjectMeta: v1.ObjectMeta{
								Labels: map[string]string{domain + "/test": "test-value"},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				pod := test.UnschedulablePod(
					test.PodOptions{
						NodeRequirements: []corev1.NodeSelectorRequirement{{Key: domain + "/test", Operator: corev1.NodeSelectorOpIn, Values: []string{"test-value"}}},
					},
				)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Labels).To(HaveKeyWithValue(domain+"/test", "test-value"))
			}
		})
		It("should label nodes with labels in the subdomain from kubernetes domains", func() {
			for _, domain := range []string{"kubernetes.io", "k8s.io"} {
				nodePool := test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							ObjectMeta: v1.ObjectMeta{
								Labels: map[string]string{"subdomain." + domain + "/test": "test-value"},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				pod := test.UnschedulablePod(
					test.PodOptions{
						NodeRequirements: []corev1.NodeSelectorRequirement{{Key: "subdomain." + domain + "/test", Operator: corev1.NodeSelectorOpIn, Values: []string{"test-value"}}},
					},
				)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Labels).To(HaveKeyWithValue("subdomain."+domain+"/test", "test-value"))
			}
		})
		It("should not label nodes with well-known labels from requirements", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Requirements: []v1.NodeSelectorRequirementWithMinValues{
								{Key: "foo", Operator: corev1.NodeSelectorOpIn, Values: []string{"bar"}},
								{Key: corev1.LabelWindowsBuild, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"test-value"}},
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).ToNot(HaveKeyWithValue(corev1.LabelWindowsBuild, "test-value"))
			Expect(node.Labels).To(HaveKeyWithValue("foo", "bar"))
		})
	})
	Context("Taints", func() {
		It("should schedule pods that tolerate taints", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Taints: []corev1.Taint{{Key: "nvidia.com/gpu", Value: "true", Effect: corev1.TaintEffectNoSchedule}},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pods := []*corev1.Pod{
				test.UnschedulablePod(
					test.PodOptions{Tolerations: []corev1.Toleration{
						{
							Key:      "nvidia.com/gpu",
							Operator: corev1.TolerationOpEqual,
							Value:    "true",
							Effect:   corev1.TaintEffectNoSchedule,
						},
					}}),
				test.UnschedulablePod(
					test.PodOptions{Tolerations: []corev1.Toleration{
						{
							Key:      "nvidia.com/gpu",
							Operator: corev1.TolerationOpExists,
							Effect:   corev1.TaintEffectNoSchedule,
						},
					}}),
				test.UnschedulablePod(
					test.PodOptions{Tolerations: []corev1.Toleration{
						{
							Key:      "nvidia.com/gpu",
							Operator: corev1.TolerationOpExists,
						},
					}}),
				test.UnschedulablePod(
					test.PodOptions{Tolerations: []corev1.Toleration{
						{
							Operator: corev1.TolerationOpExists,
						},
					}}),
			}
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
			for _, pod := range pods {
				ExpectScheduled(ctx, env.Client, pod)
			}
		})
	})
	Context("NodeClaim Creation", func() {
		It("should name each NodeClaim before it creates it, as generateName would", func() {
			nodePool := test.NodePool()
			ExpectApplied(ctx, env.Client, nodePool)
			results := ExpectProvisionedResults(ctx, env.Client, prov, test.UnschedulablePod())
			Expect(results.NewNodeClaims).To(HaveLen(1))
			names, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
			Expect(err).ToNot(HaveOccurred())
			for i, name := range names {
				Expect(name).To(MatchRegexp(`^%s-[a-z0-9]{5}$`, nodePool.Name))
				Expect(results.NewNodeClaims[i].Name).To(Equal(name), "the NodeClaim was created under another name than it was given")
				Expect(ExpectExists(ctx, env.Client, &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}}).GenerateName).To(BeEmpty())
			}
		})
		It("should release what it reserved for a NodeClaim whose name another NodeClaim has", func() {
			nodePool := test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{
				Limits: v1.Limits(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100")}),
			}})
			ExpectApplied(ctx, env.Client, nodePool)
			taken := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodePool.Name + "-taken"}})
			ExpectApplied(ctx, env.Client, taken)
			results := ExpectProvisionedResults(ctx, env.Client, prov, test.UnschedulablePod())
			Expect(results.NewNodeClaims).To(HaveLen(1))
			results.NewNodeClaims[0].Name = taken.Name
			_, err := prov.CreateNodeClaims(ctx, results.NewNodeClaims)
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "created a NodeClaim under a name another has: %v", err)
			Eventually(func(g Gomega) {
				g.Expect(nodepool.Permitted(cs.NodePools.Reader, nodePool.Name)).To(BeEmpty())
			}).Should(Succeed())
		})
		It("should create a nodeclaim request with expected requirements", func() {
			nodePool := test.NodePool()
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			ExpectNodeClaimRequirements(cloudProvider.CreateCalls[0],
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   lo.Keys(instanceTypeMap),
				},
				corev1.NodeSelectorRequirement{
					Key:      v1.NodePoolLabelKey,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{nodePool.Name},
				},
			)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request with additional expected requirements", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Requirements: []v1.NodeSelectorRequirementWithMinValues{
								{
									Key:      "custom-requirement-key",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"value"},
								},
								{
									Key:      "custom-requirement-key2",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"value"},
								},
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			ExpectNodeClaimRequirements(cloudProvider.CreateCalls[0],
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   lo.Keys(instanceTypeMap),
				},
				corev1.NodeSelectorRequirement{
					Key:      v1.NodePoolLabelKey,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{nodePool.Name},
				},
				corev1.NodeSelectorRequirement{
					Key:      "custom-requirement-key",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"value"},
				},
				corev1.NodeSelectorRequirement{
					Key:      "custom-requirement-key2",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"value"},
				},
			)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request restricting instance types on architecture", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Requirements: []v1.NodeSelectorRequirementWithMinValues{
								{
									Key:      corev1.LabelArchStable,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"arm64"},
								},
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))

			// Expect a more restricted set of instance types
			ExpectNodeClaimRequirements(cloudProvider.CreateCalls[0],
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelArchStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"arm64"},
				},
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"arm-instance-type"},
				},
			)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request restricting instance types on operating system", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Requirements: []v1.NodeSelectorRequirementWithMinValues{
								{
									Key:      corev1.LabelOSStable,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"ios"},
								},
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))

			// Expect a more restricted set of instance types
			ExpectNodeClaimRequirements(cloudProvider.CreateCalls[0],
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelOSStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"ios"},
				},
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"arm-instance-type"},
				},
			)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request restricting instance types based on pod resource requests", func() {
			nodePool := test.NodePool()
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						fake.ResourceGPUVendorA: resource.MustParse("1"),
					},
					Limits: corev1.ResourceList{
						fake.ResourceGPUVendorA: resource.MustParse("1"),
					},
				},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))

			// Expect a more restricted set of instance types
			ExpectNodeClaimRequirements(cloudProvider.CreateCalls[0],
				corev1.NodeSelectorRequirement{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"gpu-vendor-instance-type"},
				},
			)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request with the correct owner reference", func() {
			nodePool := test.NodePool()
			ExpectApplied(ctx, env.Client, nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			Expect(cloudProvider.CreateCalls[0].OwnerReferences).To(ContainElement(
				metav1.OwnerReference{
					APIVersion:         "karpenter.sh/v1",
					Kind:               "NodePool",
					Name:               nodePool.Name,
					UID:                nodePool.UID,
					BlockOwnerDeletion: new(true),
				},
			))
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim request propagating the nodeClass reference", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							NodeClassRef: &v1.NodeClassReference{
								Group: "karpenter.test.sh",
								Kind:  "TestNodeClass",
								Name:  "test",
							},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, test.NodeClass(v1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: "test"}}), nodePool)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)

			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			Expect(cloudProvider.CreateCalls[0].Spec.NodeClassRef).To(Equal(
				&v1.NodeClassReference{
					Group: "karpenter.test.sh",
					Kind:  "TestNodeClass",
					Name:  "test",
				},
			))
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim with resource requests", func() {
			ExpectApplied(ctx, env.Client, test.NodePool())
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:      resource.MustParse("1"),
							corev1.ResourceMemory:   resource.MustParse("1Mi"),
							fake.ResourceGPUVendorA: resource.MustParse("1"),
						},
						Limits: corev1.ResourceList{
							fake.ResourceGPUVendorA: resource.MustParse("1"),
						},
					},
				})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			Expect(cloudProvider.CreateCalls[0].Spec.Resources.Requests).To(HaveLen(4))
			ExpectNodeClaimRequests(cloudProvider.CreateCalls[0], corev1.ResourceList{
				corev1.ResourceCPU:      resource.MustParse("1"),
				corev1.ResourceMemory:   resource.MustParse("1Mi"),
				fake.ResourceGPUVendorA: resource.MustParse("1"),
				corev1.ResourcePods:     resource.MustParse("1"),
			})
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should create a nodeclaim with resource requests with daemon overhead", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				}},
			))
			pod := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			ExpectNodeClaimRequests(cloudProvider.CreateCalls[0], corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("2Mi"),
				corev1.ResourcePods:   resource.MustParse("2"),
			})
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should not double-count daemon overhead when multiple pods are scheduled to the same nodeclaim", func() {
			ExpectApplied(ctx, env.Client, test.NodePool(), test.DaemonSet(
				test.DaemonSetOptions{PodOptions: test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				}},
			))
			pod1 := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				},
			)
			pod2 := test.UnschedulablePod(
				test.PodOptions{
					ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				},
			)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod1, pod2)
			Expect(cloudProvider.CreateCalls).To(HaveLen(1))
			// Total should be: 2 pods (1 cpu each) + 1 daemon (1 cpu) = 3 cpu, not 4 cpu
			ExpectNodeClaimRequests(cloudProvider.CreateCalls[0], corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("3Mi"),
				corev1.ResourcePods:   resource.MustParse("3"),
			})
			ExpectScheduled(ctx, env.Client, pod1)
			ExpectScheduled(ctx, env.Client, pod2)
		})
	})
	Context("Volume Topology Requirements", func() {
		var storageClass *storagev1.StorageClass
		BeforeEach(func() {
			storageClass = test.StorageClass(test.StorageClassOptions{
				Zones:             []string{"test-zone-2", "test-zone-3"},
				VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer),
			})
		})
		It("should not schedule if invalid pvc", func() {
			ExpectApplied(ctx, env.Client, test.NodePool())
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{"invalid"},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectMetricGaugeValue(pscheduling.IgnoredPodCount, 1, nil)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule with an empty storage class if the pvc is bound", func() {
			storageClass := ""
			volumeName := "test-volume"
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: &storageClass,
				VolumeName:       volumeName,
			})
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: volumeName,
				},
				StorageClassName: storageClass,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim, persistentVolume)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should not schedule with an empty storage class if the pvc is not bound", func() {
			storageClass := ""
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &storageClass})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule with a missing storage class if the pvc is bound", func() {
			missingStorageClass := "missing-storage-class"
			volumeName := "test-volume"
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: &missingStorageClass,
				VolumeName:       volumeName,
			})
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: volumeName,
				},
				StorageClassName: missingStorageClass,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim, persistentVolume)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should not schedule with a missing storage class if the pvc is not bound", func() {
			missingStorageClass := "missing-storage-class"
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: &missingStorageClass,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule valid pods when a pod with an invalid pvc is encountered (pvc)", func() {
			ExpectApplied(ctx, env.Client, test.NodePool())
			invalidPod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{"invalid"},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, invalidPod)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, invalidPod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should schedule valid pods when a pod with an invalid pvc is encountered (storage class)", func() {
			invalidStorageClass := "invalid-storage-class"
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &invalidStorageClass})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim)
			invalidPod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, invalidPod)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, invalidPod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should schedule valid pods when a pod with an invalid pvc is encountered (volume name)", func() {
			invalidVolumeName := "invalid-volume-name"
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: invalidVolumeName})
			ExpectApplied(ctx, env.Client, test.NodePool(), persistentVolumeClaim)
			invalidPod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, invalidPod)
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, invalidPod)
			ExpectScheduled(ctx, env.Client, pod)
		})
		It("should schedule to storage class zones if volume does not exist", func() {
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1", "test-zone-3"},
				}},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-3"))
		})
		It("should schedule to storage class zones if volume does not exist (ephemeral volume)", func() {
			pod := test.UnschedulablePod(test.PodOptions{
				EphemeralVolumeTemplates: []test.EphemeralVolumeTemplateOptions{
					{
						StorageClassName: &storageClass.Name,
					},
				},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1", "test-zone-3"},
				}},
			})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%s", pod.Name, pod.Spec.Volumes[0].Name),
				},
				StorageClassName: &storageClass.Name,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-3"))
		})
		It("should not schedule if storage class zones are incompatible", func() {
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"},
				}},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule if storage class zones are incompatible (ephemeral volume)", func() {
			pod := test.UnschedulablePod(test.PodOptions{
				EphemeralVolumeTemplates: []test.EphemeralVolumeTemplateOptions{
					{
						StorageClassName: &storageClass.Name,
					},
				},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"},
				}},
			})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%s", pod.Name, pod.Spec.Volumes[0].Name),
				},
				StorageClassName: &storageClass.Name,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should schedule to volume zones if volume already bound", func() {
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{"test-zone-3"}})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: persistentVolume.Name, StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim, persistentVolume)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-3"))
		})
		It("should schedule to volume zones if volume already bound (ephemeral volume)", func() {
			pod := test.UnschedulablePod(test.PodOptions{
				EphemeralVolumeTemplates: []test.EphemeralVolumeTemplateOptions{
					{
						StorageClassName: &storageClass.Name,
					},
				},
			})
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{"test-zone-3"}})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%s", pod.Name, pod.Spec.Volumes[0].Name),
				},
				VolumeName:       persistentVolume.Name,
				StorageClassName: &storageClass.Name,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, pod, persistentVolumeClaim, persistentVolume)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-3"))
		})
		DescribeTable("should ignore hostname affinity scheduling when using local path volumes",
			func(volumeOptions test.PersistentVolumeOptions) {
				// StorageClass that references "no-provisioner" and is used for local volume storage
				storageClass = test.StorageClass(test.StorageClassOptions{
					ObjectMeta: metav1.ObjectMeta{
						Name: "local-path",
					},
					Provisioner: new("kubernetes.io/no-provisioner"),
				})
				// Create a PersistentVolume that is using a random node name for its affinity
				persistentVolume := test.PersistentVolume(volumeOptions)
				persistentVolume.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{
					Required: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{
								MatchExpressions: []corev1.NodeSelectorRequirement{
									{
										Key:      corev1.LabelHostname,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{test.RandomName()},
									},
								},
							},
						},
					},
				}
				persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
					VolumeName:       persistentVolume.Name,
					StorageClassName: &storageClass.Name,
				})
				ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim, persistentVolume)
				pod := test.UnschedulablePod(test.PodOptions{
					PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
				})
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				// Expect that we are still able to schedule this pod to a node, even though we had a hostname affinity on it
				ExpectScheduled(ctx, env.Client, pod)
			},
			Entry("when using local volumes", test.PersistentVolumeOptions{UseLocal: true}),
			Entry("when using hostpath volumes", test.PersistentVolumeOptions{UseHostPath: true}),
		)
		DescribeTable("should ignore hostname affinity scheduling when using local path volumes (ephemeral volume)",
			func(volumeOptions test.PersistentVolumeOptions) {
				// StorageClass that references "no-provisioner" and is used for local volume storage
				storageClass = test.StorageClass(test.StorageClassOptions{
					ObjectMeta: metav1.ObjectMeta{
						Name: "local-path",
					},
					Provisioner: new("kubernetes.io/no-provisioner"),
				})
				pod := test.UnschedulablePod(test.PodOptions{
					EphemeralVolumeTemplates: []test.EphemeralVolumeTemplateOptions{
						{
							StorageClassName: &storageClass.Name,
						},
					},
				})
				persistentVolume := test.PersistentVolume(volumeOptions)
				persistentVolume.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{
					Required: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{
								MatchExpressions: []corev1.NodeSelectorRequirement{
									{
										Key:      corev1.LabelHostname,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{test.RandomName()},
									},
								},
							},
						},
					},
				}
				persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
					ObjectMeta: metav1.ObjectMeta{
						Name: fmt.Sprintf("%s-%s", pod.Name, pod.Spec.Volumes[0].Name),
					},
					VolumeName:       persistentVolume.Name,
					StorageClassName: &storageClass.Name,
				})
				ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, pod, persistentVolumeClaim, persistentVolume)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				ExpectScheduled(ctx, env.Client, pod)
			},
			Entry("when using local volumes", test.PersistentVolumeOptions{UseLocal: true}),
			Entry("when using hostpath volumes", test.PersistentVolumeOptions{UseHostPath: true}),
		)
		It("should not ignore hostname affinity when using non-local path volumes", func() {
			// This PersistentVolume is going to use a standard CSI volume for provisioning
			persistentVolume := test.PersistentVolume()
			persistentVolume.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{
				Required: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{
							MatchExpressions: []corev1.NodeSelectorRequirement{
								{
									Key:      corev1.LabelHostname,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{test.RandomName()},
								},
							},
						},
					},
				},
			}
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: persistentVolume.Name, StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim, persistentVolume)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			// Expect that this pod can't schedule because we have a hostname affinity, and we don't currently have a pod that we can schedule to
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule if volume zones are incompatible", func() {
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{"test-zone-3"}})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: persistentVolume.Name, StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim, persistentVolume)
			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"},
				}},
			})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not schedule if volume zones are incompatible (ephemeral volume)", func() {
			pod := test.UnschedulablePod(test.PodOptions{
				EphemeralVolumeTemplates: []test.EphemeralVolumeTemplateOptions{
					{
						StorageClassName: &storageClass.Name,
					},
				},
				NodeRequirements: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"},
				}},
			})
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{"test-zone-3"}})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%s", pod.Name, pod.Spec.Volumes[0].Name),
				},
				VolumeName:       persistentVolume.Name,
				StorageClassName: &storageClass.Name,
			})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, pod, persistentVolumeClaim, persistentVolume)
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})
		It("should not relax an added volume topology zone node-selector away", func() {
			persistentVolume := test.PersistentVolume(test.PersistentVolumeOptions{Zones: []string{"test-zone-3"}})
			persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{VolumeName: persistentVolume.Name, StorageClassName: &storageClass.Name})
			ExpectApplied(ctx, env.Client, test.NodePool(), storageClass, persistentVolumeClaim, persistentVolume)

			pod := test.UnschedulablePod(test.PodOptions{
				PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
				NodeRequirements: []corev1.NodeSelectorRequirement{
					{
						Key:      "example.com/label",
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"unsupported"},
					},
				},
			})

			// Add the second capacity type that is OR'd with the first. Previously we only added the volume topology requirement
			// to a single node selector term which would sometimes get relaxed away.  Now we add it to all of them to AND
			// it with each existing term.
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms = append(pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms,
				corev1.NodeSelectorTerm{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{
							Key:      v1.CapacityTypeLabelKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{v1.CapacityTypeOnDemand},
						},
					},
				})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-3"))
		})
	})
	Context("Preferential Fallback", func() {
		Context("Required", func() {
			It("should not relax the final term", func() {
				pod := test.UnschedulablePod()
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}}, // Should not be relaxed
					}},
				}}}}
				// Don't relax
				nodePool := test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"}}},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				ExpectNotScheduled(ctx, env.Client, pod)
			})
			It("should relax multiple terms", func() {
				pod := test.UnschedulablePod()
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
					}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
					}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"}},
					}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-2"}}, // OR operator, never get to this one
					}},
				}}}}
				// Success
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-1"))
			})
		})
		Context("Preferences", func() {
			It("should relax all node affinity terms", func() {
				pod := test.UnschedulablePod()
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{
					{
						Weight: 1, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
						}},
					},
					{
						Weight: 1, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
						}},
					},
				}}}
				// Success
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				ExpectScheduled(ctx, env.Client, pod)
			})
			It("should relax to use lighter weights", func() {
				pod := test.UnschedulablePod()
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{
					{
						Weight: 100, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-3"}},
						}},
					},
					{
						Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-2"}},
						}},
					},
					{
						Weight: 1, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{ // OR operator, never get to this one
							{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1"}},
						}},
					},
				}}}
				// Success
				nodePool := test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Requirements: []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"test-zone-1", "test-zone-2"}}},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Labels).To(HaveKeyWithValue(corev1.LabelTopologyZone, "test-zone-2"))
			})
			It("should tolerate PreferNoSchedule taint only after trying to relax Affinity terms", func() {
				pod := test.UnschedulablePod()
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{
					{
						Weight: 1, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
						}},
					},
					{
						Weight: 1, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"invalid"}},
						}},
					},
				}}}
				// Success
				nodePool := test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Taints: []corev1.Taint{{Key: "foo", Value: "bar", Effect: corev1.TaintEffectPreferNoSchedule}},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, nodePool)
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Spec.Taints).To(ContainElement(corev1.Taint{Key: "foo", Value: "bar", Effect: corev1.TaintEffectPreferNoSchedule}))
			})
			DescribeTable("should ignore node preferredDuringSchedulingIgnoredDuringExecution affinity", func(topologyKey string) {
				pod1 := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "foo",
						},
					},
					PodPreferences: []corev1.WeightedPodAffinityTerm{},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("2"),
						},
					},
				})
				nodePreferencePod := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "baz",
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("1"),
						},
					},
					// Create a nodePreference that can't be satisfied
					NodePreferences: []corev1.NodeSelectorRequirement{
						{
							Key:      topologyKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"value-1"},
						},
					},
				})
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod1, nodePreferencePod)

				pod1Node := ExpectScheduled(ctx, env.Client, pod1)
				podNodePreferenceNode := ExpectScheduled(ctx, env.Client, nodePreferencePod)

				Expect(pod1Node.Name).To(Equal(podNodePreferenceNode.Name))
			},
				Entry(corev1.LabelTopologyZone, corev1.LabelTopologyZone),
				Entry(corev1.LabelHostname, corev1.LabelHostname),
			)
		})
		Context("Ignore Preferences", func() {
			BeforeEach(func() {
				ctx = options.ToContext(ctx, test.Options(test.OptionsFields{PreferencePolicy: lo.ToPtr(options.PreferencePolicyIgnore)}))
			})
			It("should ignore node affinity preferences", func() {
				zone1Pod := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "foo",
						},
					},
					NodeSelector: map[string]string{
						corev1.LabelTopologyZone: "test-zone-1",
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("2"),
						},
					},
				})
				zone2Pods := test.UnschedulablePods(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "bar",
						},
					},
					NodeSelector: map[string]string{
						corev1.LabelTopologyZone: "test-zone-2",
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("3"),
						},
					},
				}, 2)
				// Create an affinity pod that has a preference to schedule in the zone2Pod
				// Without considering the preference, we would schedule the pod to the zone1Pod's node
				// because the number of pods on that node should be lower than the zone2Pod's
				nodeAffinityPod := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "baz",
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("1"),
						},
					},
					NodePreferences: []corev1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-2"},
						},
					},
				})
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, zone1Pod, zone2Pods[0], zone2Pods[1], nodeAffinityPod)

				zone1Node := ExpectScheduled(ctx, env.Client, zone1Pod)
				zone2Node := ExpectScheduled(ctx, env.Client, zone2Pods[0])
				ExpectScheduled(ctx, env.Client, zone2Pods[1])
				nodeAffinityPodNode := ExpectScheduled(ctx, env.Client, nodeAffinityPod)

				Expect(nodeAffinityPodNode.Name).To(Equal(zone1Node.Name))
				Expect(nodeAffinityPodNode.Name).ToNot(Equal(zone2Node.Name))
			})
			DescribeTable("should ignore topologySpreadConstraint preferences", func(topologyKey string) {
				opts := test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "foo"},
					},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       topologyKey,
							WhenUnsatisfiable: corev1.ScheduleAnyway,
							LabelSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"app": "foo",
								},
							},
						},
					},
				}
				pods := test.UnschedulablePods(opts, 5)
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)

				// If we were respecting preferences, we would add these pods on separate nodes
				// Because we are ignoring them, we will schedule them all on the same node
				nodeNames := sets.New[string]()
				for _, p := range pods {
					nodeNames.Insert(ExpectScheduled(ctx, env.Client, p).Name)
				}
				Expect(nodeNames).To(HaveLen(1))
			},
				Entry(corev1.LabelTopologyZone, corev1.LabelTopologyZone),
				Entry(corev1.LabelTopologyZone, corev1.LabelHostname),
			)
			DescribeTable("should ignore pod anti-affinity preferences", func(topologyKey string) {
				opts := test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "foo"},
					},
					PodAntiPreferences: []corev1.WeightedPodAffinityTerm{
						{
							Weight: 1,
							PodAffinityTerm: corev1.PodAffinityTerm{
								TopologyKey: topologyKey,
								LabelSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										"app": "foo",
									},
								},
							},
						},
					},
				}
				pods := test.UnschedulablePods(opts, 5)
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)

				// If we were respecting preferences, we would add these pods on separate nodes
				// Because we are ignoring them, we will schedule them all on the same node
				nodeNames := sets.New[string]()
				for _, p := range pods {
					nodeNames.Insert(ExpectScheduled(ctx, env.Client, p).Name)
				}
				Expect(nodeNames).To(HaveLen(1))
			},
				Entry(corev1.LabelTopologyZone, corev1.LabelTopologyZone),
				Entry(corev1.LabelTopologyZone, corev1.LabelHostname),
			)
			DescribeTable("should ignore pod affinity preferences", func(topologyKey string) {
				zone1Pod := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "foo",
						},
					},
					NodeSelector: map[string]string{
						corev1.LabelTopologyZone: "test-zone-1",
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("2"),
						},
					},
				})
				zone2Pods := test.UnschedulablePods(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "bar",
						},
					},
					NodeSelector: map[string]string{
						corev1.LabelTopologyZone: "test-zone-2",
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("3"),
						},
					},
				}, 2)
				// Create an affinity pod that has a preference to schedule in the zone2Pod
				// Without considering the preference, we would schedule the pod to the zone1Pod's node
				// because the number of pods on that node should be lower than the zone2Pod's
				affinityPod := test.UnschedulablePod(test.PodOptions{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"app": "baz",
						},
					},
					ResourceRequirements: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("1"),
						},
					},
					PodPreferences: []corev1.WeightedPodAffinityTerm{
						{
							Weight: 1,
							PodAffinityTerm: corev1.PodAffinityTerm{
								TopologyKey: topologyKey,
								LabelSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										"app": "bar",
									},
								},
							},
						},
					},
				})
				ExpectApplied(ctx, env.Client, test.NodePool())
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, zone1Pod, zone2Pods[0], zone2Pods[1], affinityPod)

				zone1Node := ExpectScheduled(ctx, env.Client, zone1Pod)
				zone2Node := ExpectScheduled(ctx, env.Client, zone2Pods[0])
				ExpectScheduled(ctx, env.Client, zone2Pods[0])
				affinityPodNode := ExpectScheduled(ctx, env.Client, affinityPod)

				Expect(affinityPodNode.Name).To(Equal(zone1Node.Name))
				Expect(affinityPodNode.Name).ToNot(Equal(zone2Node.Name))
			},
				Entry(corev1.LabelTopologyZone, corev1.LabelTopologyZone),
				Entry(corev1.LabelTopologyZone, corev1.LabelHostname),
			)
		})
	})
	Context("Multiple NodePools", func() {
		It("should schedule to an explicitly selected NodePool", func() {
			nodePool := test.NodePool()
			ExpectApplied(ctx, env.Client, nodePool, test.NodePool())
			pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: nodePool.Name}})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(nodePool.Name))
		})
		It("should schedule to a NodePool by labels", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						ObjectMeta: v1.ObjectMeta{
							Labels: map[string]string{"foo": "bar"},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, test.NodePool())
			pod := test.UnschedulablePod(test.PodOptions{NodeSelector: nodePool.Spec.Template.Labels})
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(nodePool.Name))
		})
		It("should not match NodePool with PreferNoSchedule taint when other NodePool match", func() {
			nodePool := test.NodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Template: v1.NodeClaimTemplate{
						Spec: v1.NodeClaimTemplateSpec{
							Taints: []corev1.Taint{{Key: "foo", Value: "bar", Effect: corev1.TaintEffectPreferNoSchedule}},
						},
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, test.NodePool())
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels[v1.NodePoolLabelKey]).ToNot(Equal(nodePool.Name))
		})

		Context("Weighted NodePools", func() {
			It("should schedule to the nodepool with the highest priority always", func() {
				nodePools := []client.Object{
					test.NodePool(),
					test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: new(int32(20))}}),
					test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: new(int32(100))}}),
				}
				ExpectApplied(ctx, env.Client, nodePools...)
				pods := []*corev1.Pod{
					test.UnschedulablePod(), test.UnschedulablePod(), test.UnschedulablePod(),
				}
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pods...)
				for _, pod := range pods {
					node := ExpectScheduled(ctx, env.Client, pod)
					Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(nodePools[2].GetName()))
				}
			})
			It("should schedule to explicitly selected nodepool even if other nodePools are higher priority", func() {
				targetedNodePool := test.NodePool()
				nodePools := []client.Object{
					targetedNodePool,
					test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: new(int32(20))}}),
					test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Weight: new(int32(100))}}),
				}
				ExpectApplied(ctx, env.Client, nodePools...)
				pod := test.UnschedulablePod(test.PodOptions{NodeSelector: map[string]string{v1.NodePoolLabelKey: targetedNodePool.Name}})
				ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
				node := ExpectScheduled(ctx, env.Client, pod)
				Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(targetedNodePool.Name))
			})
		})
	})

	Context("StaticNodePool", func() {
		It("should not create NodeClaims for StaticNodePool", func() {
			ExpectApplied(ctx, env.Client, test.StaticNodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Replicas: new(int64(2)),
				}},
			))
			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			ExpectNotScheduled(ctx, env.Client, pod)
		})

		It("should still provision dynamic NodeClaims when there are both Static and Dynamic NodePools", func() {
			// Should contain both static and dynamic node pool
			targetedNodePool := test.NodePool()
			staticNodePool := test.StaticNodePool(v1.NodePool{
				Spec: v1.NodePoolSpec{
					Replicas: new(int64(1)),
				}})
			ExpectApplied(ctx, env.Client, targetedNodePool, staticNodePool)

			pod := test.UnschedulablePod()
			ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
			node := ExpectScheduled(ctx, env.Client, pod)
			Expect(node.Labels[v1.NodePoolLabelKey]).ToNot(Equal(staticNodePool.Name))
			Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(targetedNodePool.Name))
		})
	})

	Context("MinValuesPolicy", func() {
		AfterEach(func() {
			ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyStrict)}))
		})

		Context("with instance type requirements", func() {
			var defaultNodePool *v1.NodePool

			BeforeEach(func() {
				// Create a nodepool with instance type minValues requirement
				defaultNodePool = test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Weight: new(int32(100)),
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Requirements: []v1.NodeSelectorRequirementWithMinValues{
									{
										Key:      corev1.LabelInstanceTypeStable,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"instance-type-1", "instance-type-2", "instance-type-3"},

										MinValues: new(3),
									},
								},
							},
						},
					},
				})
			})

			Context("with MinValuesPolicy set to Strict", func() {
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyStrict)}))
				})

				It("should not schedule when minValues requirement is not met", func() {
					// Create only two instance types, which doesn't meet the minValues=3 requirement
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes,
						fake.NewInstanceType("instance-type-1",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1-spot"}),
								Price:        0.52,
							}),
						),
						fake.NewInstanceType("instance-type-2",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2-spot"}),
								Price:        0.52,
							}),
						),
					)
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, defaultNodePool)
					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					ExpectNotScheduled(ctx, env.Client, pod)
				})
			})

			Context("with MinValuesPolicy set to BestEffort", func() {
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyBestEffort)}))
				})

				It("should schedule even when minValues requirement is not met", func() {
					// Create only two instance types, which doesn't meet the minValues=3 requirement
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes,
						fake.NewInstanceType("instance-type-1",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1-spot"}),
								Price:        0.52,
							}),
						),
						fake.NewInstanceType("instance-type-2",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2-spot"}),
								Price:        0.52,
							}),
						),
					)
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, defaultNodePool)
					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelInstanceTypeStable]).To(Equal("instance-type-1"))
					Expect(node.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))

					ExpectMetricCounterValue(metrics.NodeClaimsCreatedTotal, 1, map[string]string{
						metrics.ReasonLabel:           metrics.ProvisionedReason,
						metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
						metrics.MinValuesRelaxedLabel: "true",
					})
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"instance-type-1", "instance-type-2"},

							MinValues: new(2),
						}))
				})

				It("should relax minValues before falling back to other nodepools", func() {
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes,
						fake.NewInstanceType("instance-type-1",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1-spot"}),
								Price:        0.52,
							}),
						),
						fake.NewInstanceType("instance-type-2",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2-spot"}),
								Price:        0.52,
							}),
						),
					)
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, defaultNodePool)

					nodePoolWithNoMinValues := test.NodePool(v1.NodePool{
						Spec: v1.NodePoolSpec{
							Weight: new(int32(10)),
							Template: v1.NodeClaimTemplate{
								Spec: v1.NodeClaimTemplateSpec{
									Requirements: []v1.NodeSelectorRequirementWithMinValues{
										{
											Key:      corev1.LabelInstanceTypeStable,
											Operator: corev1.NodeSelectorOpIn,
											Values:   []string{"instance-type-1", "instance-type-2", "instance-type-3"},
										},
									},
								},
							},
						},
					})

					ExpectApplied(ctx, env.Client, nodePoolWithNoMinValues)

					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelInstanceTypeStable]).To(Equal("instance-type-1"))
					Expect(node.Annotations).To(HaveKey(v1.NodeClaimMinValuesRelaxedAnnotationKey))
					Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(defaultNodePool.Name))
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"instance-type-1", "instance-type-2"},

							MinValues: new(2),
						}))
				})

				It("should choose nodepool with higher weight when relaxing minValues", func() {
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes,
						fake.NewInstanceType("instance-type-1",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1-spot"}),
								Price:        0.52,
							}),
						),
						fake.NewInstanceType("instance-type-2",
							fake.WithArchitecture(v1.ArchitectureArm64),
							fake.WithOperatingSystems(string(corev1.Linux)),
							fake.WithResources(corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("4Gi"),
							}),
							fake.WithOfferings(cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2-spot"}),
								Price:        0.52,
							}),
						),
					)
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, defaultNodePool)

					lowerWeightNodePool := test.NodePool(v1.NodePool{
						Spec: v1.NodePoolSpec{
							Weight: new(int32(10)),
							Template: v1.NodeClaimTemplate{
								Spec: v1.NodeClaimTemplateSpec{
									Requirements: []v1.NodeSelectorRequirementWithMinValues{
										{
											Key:      corev1.LabelInstanceTypeStable,
											Operator: corev1.NodeSelectorOpIn,
											Values:   []string{"instance-type-1", "instance-type-2", "instance-type-3"},

											MinValues: new(3),
										},
									},
								},
							},
						},
					})

					ExpectApplied(ctx, env.Client, lowerWeightNodePool)

					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelInstanceTypeStable]).To(Equal("instance-type-1"))
					Expect(node.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))
					// Ensure that the nodepool with higher weight was chosen
					Expect(node.Labels[v1.NodePoolLabelKey]).To(Equal(defaultNodePool.Name))

					ExpectMetricCounterValue(metrics.NodeClaimsCreatedTotal, 1, map[string]string{
						metrics.ReasonLabel:           metrics.ProvisionedReason,
						metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
						metrics.MinValuesRelaxedLabel: "true",
					})
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"instance-type-1", "instance-type-2"},

							MinValues: new(2),
						}))
				})
			})
		})

		Context("with zone requirements", func() {
			var nodePool *v1.NodePool

			BeforeEach(func() {
				// Create a nodepool with zone minValues requirement
				nodePool = test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Requirements: []v1.NodeSelectorRequirementWithMinValues{
									{
										Key:      corev1.LabelTopologyZone,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"test-zone-1", "test-zone-2", "test-zone-3"},

										MinValues: new(3),
									},
								},
							},
						},
					},
				})
			})

			Context("with MinValuesPolicy set to Strict", func() {
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyStrict)}))
				})

				It("should not schedule when zone minValues requirement is not met", func() {
					// Create instance types with only two zones, which doesn't meet the minValues=3 requirement
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes, fake.NewInstanceType("instance-type-1",
						fake.WithArchitecture(v1.ArchitectureArm64),
						fake.WithOperatingSystems(string(corev1.Linux)),
						fake.WithResources(corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						}),
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1"}),
								Price:        0.52,
							},
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2"}),
								Price:        0.54,
							},
						),
					))
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, nodePool)
					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					ExpectNotScheduled(ctx, env.Client, pod)
				})

				It("should not schedule when pod volume topology narrows zones below minValues", func() {
					// The instance type offers all three zones, but the pod's volume topology narrows the
					// NodeClaim requirements to a single zone, which can't satisfy minValues=3
					cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{multiZoneInstanceType("instance-type-1", "test-zone-1", "test-zone-2", "test-zone-3")})

					storageClass := test.StorageClass(test.StorageClassOptions{
						Zones:             []string{"test-zone-1"},
						VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer),
					})
					persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &storageClass.Name})
					ExpectApplied(ctx, env.Client, nodePool, storageClass, persistentVolumeClaim)
					pod := test.UnschedulablePod(test.PodOptions{
						PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					ExpectNotScheduled(ctx, env.Client, pod)
				})
			})

			Context("with MinValuesPolicy set to BestEffort", func() {
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyBestEffort)}))
				})

				It("should schedule even when zone minValues requirement is not met", func() {
					// Create instance types with only two zones, which doesn't meet the minValues=3 requirement
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes, fake.NewInstanceType("instance-type-1",
						fake.WithArchitecture(v1.ArchitectureArm64),
						fake.WithOperatingSystems(string(corev1.Linux)),
						fake.WithResources(corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						}),
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1"}),
								Price:        0.52,
							},
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2"}),
								Price:        0.54,
							},
						),
					))
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, nodePool)
					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelInstanceTypeStable]).To(Equal("instance-type-1"))
					Expect(node.Labels[corev1.LabelTopologyZone]).To(Or(Equal("test-zone-1"), Equal("test-zone-2")))
					Expect(node.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))

					ExpectMetricCounterValue(metrics.NodeClaimsCreatedTotal, 1, map[string]string{
						metrics.ReasonLabel:           metrics.ProvisionedReason,
						metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
						metrics.MinValuesRelaxedLabel: "true",
					})
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-1", "test-zone-2", "test-zone-3"},

							MinValues: new(2),
						}))
				})

				It("should relax minValues when pod volume topology narrows zones below minValues", func() {
					// The instance type offers all three zones, but the pod's volume topology narrows the
					// NodeClaim requirements to a single zone. minValues must be relaxed against the narrowed
					// requirements, otherwise the NodeClaim is created with one zone value and minValues=3,
					// which fails CRD validation
					cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{multiZoneInstanceType("instance-type-1", "test-zone-1", "test-zone-2", "test-zone-3")})

					storageClass := test.StorageClass(test.StorageClassOptions{
						Zones:             []string{"test-zone-1"},
						VolumeBindingMode: lo.ToPtr(storagev1.VolumeBindingWaitForFirstConsumer),
					})
					persistentVolumeClaim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: &storageClass.Name})
					ExpectApplied(ctx, env.Client, nodePool, storageClass, persistentVolumeClaim)
					pod := test.UnschedulablePod(test.PodOptions{
						PersistentVolumeClaims: []string{persistentVolumeClaim.Name},
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelTopologyZone]).To(Equal("test-zone-1"))
					Expect(node.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-1"},

							MinValues: new(1),
						}))
				})
			})
		})

		Context("with both instance type and zone requirements", func() {
			var defaultNodePool *v1.NodePool

			BeforeEach(func() {
				// Create a nodepool with instance type minValues requirement
				defaultNodePool = test.NodePool(v1.NodePool{
					Spec: v1.NodePoolSpec{
						Weight: new(int32(100)),
						Template: v1.NodeClaimTemplate{
							Spec: v1.NodeClaimTemplateSpec{
								Requirements: []v1.NodeSelectorRequirementWithMinValues{
									{
										Key:      corev1.LabelInstanceTypeStable,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"instance-type-1", "instance-type-2", "instance-type-3"},

										MinValues: new(3),
									},
									{
										Key:      corev1.LabelTopologyZone,
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"test-zone-1", "test-zone-2", "test-zone-3"},

										MinValues: new(3),
									},
								},
							},
						},
					},
				})
			})

			Context("with MinValuesPolicy set to BestEffort", func() {
				BeforeEach(func() {
					ctx = options.ToContext(ctx, test.Options(test.OptionsFields{MinValuesPolicy: lo.ToPtr(options.MinValuesPolicyBestEffort)}))
				})

				It("should schedule when minValues requirement is not met", func() {
					var instanceTypes []*cloudprovider.InstanceType
					instanceTypes = append(instanceTypes, fake.NewInstanceType("instance-type-1",
						fake.WithArchitecture(v1.ArchitectureArm64),
						fake.WithOperatingSystems(string(corev1.Linux)),
						fake.WithResources(corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						}),
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-1"}),
								Price:        0.52,
							},
							cloudprovider.Offering{
								Available:    true,
								Compatible:   true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: "test-zone-2"}),
								Price:        0.54,
							},
						),
					))
					cloudProvider.SetInstanceTypes(instanceTypes)

					ExpectApplied(ctx, env.Client, defaultNodePool)
					pod := test.UnschedulablePod(test.PodOptions{
						ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.9"),
							corev1.ResourceMemory: resource.MustParse("0.9Gi")},
						},
					})

					ExpectProvisioned(ctx, env.Client, cloudProvider, prov, pod)
					node := ExpectScheduled(ctx, env.Client, pod)
					nodeClaim := cloudProvider.CreateCalls[0]
					Expect(node.Labels[corev1.LabelInstanceTypeStable]).To(Equal("instance-type-1"))
					Expect(node.Labels[corev1.LabelTopologyZone]).To(Or(Equal("test-zone-1"), Equal("test-zone-2")))
					Expect(node.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))
					Expect(nodeClaim.Annotations[v1.NodeClaimMinValuesRelaxedAnnotationKey]).To(Equal("true"))
					Expect(nodeClaim.Spec.Requirements).To(ContainElements(
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"instance-type-1"},

							MinValues: new(1),
						},
						v1.NodeSelectorRequirementWithMinValues{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-1", "test-zone-2", "test-zone-3"},

							MinValues: new(2),
						}))

					ExpectMetricCounterValue(metrics.NodeClaimsCreatedTotal, 1, map[string]string{
						metrics.ReasonLabel:           metrics.ProvisionedReason,
						metrics.NodePoolLabel:         nodeClaim.Labels[v1.NodePoolLabelKey],
						metrics.MinValuesRelaxedLabel: "true",
					})
				})
			})
		})
	})
})

func ExpectNodeClaimRequirements(nodeClaim *v1.NodeClaim, requirements ...corev1.NodeSelectorRequirement) {
	GinkgoHelper()
	for _, requirement := range requirements {
		req, ok := lo.Find(nodeClaim.Spec.Requirements, func(r v1.NodeSelectorRequirementWithMinValues) bool {
			return r.Key == requirement.Key && string(r.Operator) == string(requirement.Operator)
		})
		Expect(ok).To(BeTrue())

		have := sets.New(req.Values...)
		expected := sets.New(requirement.Values...)
		Expect(have.Len()).To(Equal(expected.Len()))
		Expect(have.Intersection(expected).Len()).To(Equal(expected.Len()))
	}
}

func ExpectNodeClaimRequests(nodeClaim *v1.NodeClaim, resources corev1.ResourceList) {
	GinkgoHelper()
	for name, value := range resources {
		v := nodeClaim.Spec.Resources.Requests[name]
		Expect(v.AsApproximateFloat64()).To(BeNumerically("~", value.AsApproximateFloat64(), 10))
	}
}

func multiZoneInstanceType(name string, zones ...string) *cloudprovider.InstanceType {
	return fake.NewInstanceType(name,
		fake.WithArchitecture(v1.ArchitectureArm64),
		fake.WithOperatingSystems(string(corev1.Linux)),
		fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		}),
		fake.WithOfferings(lo.Map(zones, func(zone string, _ int) cloudprovider.Offering {
			return cloudprovider.Offering{
				Available:    true,
				Compatible:   true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{v1.CapacityTypeLabelKey: v1.CapacityTypeSpot, corev1.LabelTopologyZone: zone}),
				Price:        0.52,
			}
		})...),
	)
}

func AddInstanceResources(instanceTypes []*cloudprovider.InstanceType, resources corev1.ResourceList) []*cloudprovider.InstanceType {
	price := fake.PriceFromResources(resources)
	instanceTypes = append(instanceTypes, fake.NewInstanceType("example",
		fake.WithArchitecture("arch"),
		fake.WithResources(resources),
		fake.WithOperatingSystems(string(corev1.Linux)),
		fake.WithOfferings(cloudprovider.Offering{
			Available:  true,
			Compatible: true,
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeSpot,
				corev1.LabelTopologyZone: "test-zone-1",
			}),
			Price: price,
		}),
	))
	return instanceTypes
}

// ack acks the pods as the provisioning pod controller does when it triggers the provisioner for them, through the
// provisioner's Scheduling handle.
func ack(pods ...*corev1.Pod) {
	GinkgoHelper()
	for _, pod := range pods {
		ExpectReconcileSucceeded(ctx, provisioning.NewPodController(env.Overlay, prov), client.ObjectKeyFromObject(pod))
	}
}
