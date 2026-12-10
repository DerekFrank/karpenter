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

package cluster_test

import (
	"context"
	"errors"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/state/overlay"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// recordingManager is a manager that records the runnables added to it, for a spec that starts them itself, with
// cacheSyncTimeout as its controllers' CacheSyncTimeout.
type recordingManager struct {
	manager.Manager
	runnables        []manager.Runnable
	cacheSyncTimeout time.Duration
}

func (m *recordingManager) Add(r manager.Runnable) error {
	m.runnables = append(m.runnables, r)
	return nil
}

func (m *recordingManager) GetControllerOptions() config.Controller {
	return config.Controller{CacheSyncTimeout: m.cacheSyncTimeout}
}

// start starts every runnable added, until ctx is done.
func (m *recordingManager) start(ctx context.Context) {
	for _, r := range m.runnables {
		go func() { _ = r.Start(ctx) }()
	}
}

// gate starts the gate, the first runnable added, until ctx is done, and returns what its Start returns.
func (m *recordingManager) gate(ctx context.Context) <-chan error {
	done := make(chan error, 1)
	go func() { done <- m.runnables[0].Start(ctx) }()
	return done
}

// startedController is a controller whose one runnable closes started once it starts.
type startedController struct {
	started chan struct{}
	leader  bool
}

func newStartedController(leader bool) startedController {
	return startedController{started: make(chan struct{}), leader: leader}
}

func (c startedController) Register(_ context.Context, m manager.Manager) error { return m.Add(c) }

func (c startedController) Start(ctx context.Context) error {
	close(c.started)
	<-ctx.Done()
	return nil
}

func (c startedController) NeedLeaderElection() bool { return c.leader }

// warmedController is a controller whose one runnable warms up, as a controller-runtime controller with warmup on does.
type warmedController struct{ startedController }

func (c warmedController) Register(_ context.Context, m manager.Manager) error { return m.Add(c) }

func (c warmedController) Warmup(context.Context) error { return nil }

// waitingOn names the first store or hook the gate of s waits on, or "" once s is hydrated.
func waitingOn(s karpentercluster.State) string {
	name, _ := karpentercluster.WaitingOn(s)
	return name
}

var _ = Describe("RegisterControllers", func() {
	// newState builds cluster state over overlaid, closed when the spec ends, with its PVC drivers' initial list
	// resolved, as the PVC driver feed State.RegisterHydrators registers resolves it. No instance type feed runs against it.
	newState := func(ctx context.Context, overlaid karpentercluster.Sources, opts ...option.Function[karpentercluster.Options]) karpentercluster.State {
		GinkgoHelper()
		s := karpentercluster.New(ctx, env.Clock, overlaid, cloudProvider, opts...)
		DeferCleanup(s.Close)
		Expect(s.PVCDriverFeed(env.Overlay).Hydrate(ctx)).To(Succeed())
		return s
	}
	var m *recordingManager
	var c startedController
	var started context.Context
	BeforeEach(func() {
		m = &recordingManager{cacheSyncTimeout: time.Minute}
		c = newStartedController(true)
		var stop func()
		started, stop = context.WithCancel(ctx)
		DeferCleanup(stop)
	})

	It("should start no controller until every store has synced", func() {
		// The pod informer hasn't synced as cluster state is built, as before its first List.
		overlaid, synced := env.UnsyncedOverlay(ctx, karpentercluster.Kinds(ctx), &corev1.Pod{})
		s := newState(ctx, overlaid)
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		m.start(started)
		// The pod store starts as State.RegisterHydrators' runnable.
		go func() { _ = s.Pods.Start(started) }()

		Consistently(c.started, "300ms").ShouldNot(BeClosed(), "started before the pod store synced")
		Expect(waitingOn(s)).To(Equal("Pod"))
		synced()
		Eventually(c.started).Should(BeClosed())
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
	})
	It("should name a NodeClass store after its Kind while it waits on it", func() {
		// The TestNodeClass informer hasn't synced as cluster state is built.
		overlaid, _ := env.UnsyncedOverlay(ctx, karpentercluster.Kinds(ctx), &testv1alpha1.TestNodeClass{})
		s := newState(ctx, overlaid)
		Expect(waitingOn(s)).To(Equal("TestNodeClass"))
	})
	It("should start no controller until the PVC driver feed has resolved its initial list", func() {
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, cloudProvider)
		DeferCleanup(s.Close)
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Expect(waitingOn(s)).To(Equal("PVCs"))
		Expect(s.PVCDriverFeed(env.Overlay).Hydrate(ctx)).To(Succeed())
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
	})
	It("should fail the gate, naming the store, once a store hasn't synced within the CacheSyncTimeout", func() {
		overlaid, _ := env.UnsyncedOverlay(ctx, karpentercluster.Kinds(ctx), &corev1.Pod{})
		s := newState(ctx, overlaid)
		m.cacheSyncTimeout = 200 * time.Millisecond
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		Eventually(m.gate(started), "5s").Should(Receive(MatchError(ContainSubstring("Pod"))))
		Expect(c.started).ToNot(BeClosed())
	})
	It("should start no controller until the feed has attempted every NodeClass", func() {
		s := newState(ctx, env.Overlay)
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		gate := m.gate(started)
		go func() { _ = m.runnables[1].Start(started) }()

		Consistently(c.started, "300ms").ShouldNot(BeClosed(), "started before the feed attempted the NodeClass")
		name, detail := karpentercluster.WaitingOn(s)
		Expect(name).To(Equal("InstanceTypes"))
		Expect(detail).To(ContainSubstring(test.DefaultNodeClass().Name))
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Eventually(gate).Should(Receive(BeNil()))
		Eventually(c.started).Should(BeClosed())
	})
	It("should fail the gate, naming the NodeClass, once the feed hasn't attempted it within the CacheSyncTimeout, as while the cloud provider is down", func() {
		s := newState(ctx, env.Overlay)
		m.cacheSyncTimeout = 200 * time.Millisecond
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		Eventually(m.gate(started), "5s").Should(Receive(MatchError(And(ContainSubstring("InstanceTypes"),
			ContainSubstring(test.DefaultNodeClass().Name)))))
		Expect(c.started).ToNot(BeClosed())
	})
	It("should start the controllers once the feed failed a NodeClass, without its instance types", func() {
		s := newState(ctx, env.Overlay)
		Expect(karpentercluster.Hydrated(s)).To(BeFalse())
		// The provider fails the NodeClass, as one that's broken, or a provider that's down, does.
		cloudProvider.SetErrorForNodeClass(test.DefaultNodeClass().Name, errors.New("unavailable"))
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).ToNot(Succeed())
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
		_, synced := instancetype.NodeClass(s.InstanceTypes, *nodePool.Spec.Template.Spec.NodeClassRef)
		Expect(synced).To(BeFalse(), "the failed NodeClass's instance types read as synced")
	})
	It("should start no controller until a prediction source hydrates the prediction store, with the PredictionEnabled feature gate", func() {
		predicting := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{PredictionEnabled: new(true)}}))
		s := newState(predicting, env.Overlay, karpentercluster.WithPredictions(env.Overlay))
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Expect(waitingOn(s)).To(Equal("Predictions"))
		MarkPredictionsHydrated(s.Predictions)
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
	})
	It("should start no controller until the device allocation feed has seeded the devices, without --ignore-dra-requests", func() {
		allocating := options.ToContext(ctx, test.Options(test.OptionsFields{IgnoreDRARequests: new(false)}))
		s := newState(allocating, env.Overlay)
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Expect(waitingOn(s)).To(Equal("DeviceAllocations"))
		Expect(deviceallocation.NewController(env.Overlay, s.Devices).Hydrate(ctx)).To(Succeed())
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
	})
	It("should not wait for the prediction store without the PredictionEnabled feature gate", func() {
		s := newState(ctx, env.Overlay, karpentercluster.WithPredictions(env.Overlay))
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Expect(karpentercluster.Hydrated(s)).To(BeTrue())
	})
	It("should keep whether each controller's runnable needs leader election, and add the gate once", func() {
		follower := newStartedController(false)
		Expect(cs.RegisterControllers(ctx, m, c)).To(Succeed())
		Expect(cs.RegisterControllers(ctx, m, follower)).To(Succeed())
		// The gate, then each controller's runnable.
		Expect(m.runnables).To(HaveLen(3))
		Expect(m.runnables[1].(manager.LeaderElectionRunnable).NeedLeaderElection()).To(BeTrue())
		Expect(m.runnables[2].(manager.LeaderElectionRunnable).NeedLeaderElection()).To(BeFalse())
	})
	It("should run a standby with warmup on, whose hydrators wait on stores it never starts", func() {
		// Another replica holds the lease, so this one stays a standby: its leader-elected stores never start.
		const leaseName = "standby-warmup"
		ExpectApplied(ctx, env.Client, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: "default"},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       new("another-replica"),
				LeaseDurationSeconds: new(int32(3600)),
				AcquireTime:          &metav1.MicroTime{Time: time.Now()},
				RenewTime:            &metav1.MicroTime{Time: time.Now()},
			},
		})
		const cacheSyncTimeout = time.Second
		var overlaid *overlay.Client
		mgr := lo.Must(manager.New(env.Config, manager.Options{
			Scheme:                  scheme.Scheme,
			LeaderElection:          true,
			LeaderElectionID:        leaseName,
			LeaderElectionNamespace: "default",
			Metrics:                 metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:  "0",
			Controller:              config.Controller{EnableWarmup: new(true), CacheSyncTimeout: cacheSyncTimeout, SkipNameValidation: new(true)},
			NewClient: func(cfg *rest.Config, opts client.Options) (client.Client, error) {
				c, err := client.New(cfg, opts)
				if err != nil {
					return nil, err
				}
				overlaid, err = overlay.New(ctx, c, opts.Cache.Reader.(cache.Informers), karpentercluster.Kinds(ctx)...)
				return overlaid, err
			},
		}))
		s := karpentercluster.New(ctx, env.Clock, overlaid, cloudProvider)
		DeferCleanup(s.Close)
		Expect(s.RegisterHydrators(ctx, mgr)).To(Succeed())
		failed := make(chan error, 1)
		go func() { failed <- mgr.Start(started) }()
		Consistently(failed, 4*cacheSyncTimeout).ShouldNot(Receive(), "the standby's manager failed")
	})
	It("should add a controller's runnable without its warmup, which would wait on stores a standby never starts", func() {
		Expect(cs.RegisterControllers(ctx, m, warmedController{c})).To(Succeed())
		Expect(m.runnables).To(HaveLen(2))
		_, warms := m.runnables[1].(interface{ Warmup(context.Context) error })
		Expect(warms).To(BeFalse())
	})
})
