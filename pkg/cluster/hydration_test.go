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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// recordingManager is a manager that records the runnables added to it, for a spec that starts them itself.
type recordingManager struct {
	manager.Manager
	runnables []manager.Runnable
}

func (m *recordingManager) Add(r manager.Runnable) error {
	m.runnables = append(m.runnables, r)
	return nil
}

// start starts every runnable added, until ctx is done.
func (m *recordingManager) start(ctx context.Context) {
	for _, r := range m.runnables {
		go func() { _ = r.Start(ctx) }()
	}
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

var _ = Describe("RegisterControllers", func() {
	It("should start no controller until every store has synced", func() {
		// The pod informer hasn't synced as cluster state is built, as before its first List.
		overlaid, synced := env.UnsyncedOverlay(ctx, karpentercluster.Kinds(ctx), &corev1.Pod{})
		s := karpentercluster.New(ctx, env.Clock, overlaid, cloudProvider)
		DeferCleanup(s.Close)
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())

		m := &recordingManager{}
		c := newStartedController(true)
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		m.start(started)
		// The pod store starts as State.Register's runnable.
		go func() { _ = s.Pods.Start(started) }()

		Consistently(c.started, "300ms").ShouldNot(BeClosed(), "started before the pod store synced")
		Expect(s.Hydrated()).To(BeFalse())
		synced()
		Eventually(c.started).Should(BeClosed())
		Expect(s.Hydrated()).To(BeTrue())
	})
	It("should start no controller until every NodeClass's instance types are published", func() {
		// No instance type feed runs against s until the spec runs one.
		s := karpentercluster.New(ctx, env.Clock, env.Overlay, cloudProvider)
		DeferCleanup(s.Close)
		m := &recordingManager{}
		c := newStartedController(true)
		Expect(s.RegisterControllers(ctx, m, c)).To(Succeed())
		started, stop := context.WithCancel(ctx)
		DeferCleanup(stop)
		m.start(started)

		Consistently(c.started, "300ms").ShouldNot(BeClosed(), "started before the NodeClass was published")
		Expect(s.Hydrated()).To(BeFalse())
		Expect(PublishInstanceTypes(ctx, s, cloudProvider, test.DefaultNodeClass().Name)).To(Succeed())
		Eventually(c.started).Should(BeClosed())
	})
	It("should keep whether each controller's runnable needs leader election, and add the gate once", func() {
		m := &recordingManager{}
		leader, follower := newStartedController(true), newStartedController(false)
		Expect(cs.RegisterControllers(ctx, m, leader)).To(Succeed())
		Expect(cs.RegisterControllers(ctx, m, follower)).To(Succeed())
		// The gate, then each controller's runnable.
		Expect(m.runnables).To(HaveLen(3))
		Expect(m.runnables[1].(manager.LeaderElectionRunnable).NeedLeaderElection()).To(BeTrue())
		Expect(m.runnables[2].(manager.LeaderElectionRunnable).NeedLeaderElection()).To(BeFalse())
	})
})
