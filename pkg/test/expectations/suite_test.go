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

package expectations

import (
	"context"
	"errors"
	"math/rand"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var env *test.Environment
var cloudProvider *fake.CloudProvider

func TestExpectations(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Expectations")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})

// feedOf returns the env-run instance type feed of s.
func feedOf(s karpentercluster.State) *instanceTypeFeed {
	GinkgoHelper()
	for _, a := range env.Client.(*test.SyncingClient).Awaiters() {
		if f, ok := a.(*instanceTypeFeed); ok && f.state.NodeClasses == s.NodeClasses {
			return f
		}
	}
	Fail("the cluster state runs no instance type feed")
	return nil
}

var _ = Describe("NewClusterState", func() {
	var nodeClass *v1alpha1.TestNodeClass
	var nodePool *v1.NodePool
	var ref v1.NodeClassReference
	BeforeEach(func() {
		nodeClass = test.NodeClass()
		nodePool = test.NodePool()
		nodePool.Spec.Template.Spec.NodeClassRef.Name = nodeClass.Name
		ref = *nodePool.Spec.Template.Spec.NodeClassRef
	})
	published := func(s karpentercluster.State) bool {
		e, ok := nodeclass.Get(s.NodeClasses, ref)
		return ok && nodeclass.Published(e)
	}
	It("should return a write of a NodePool's NodeClass once the instance type feed publishes it", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(published(s)).To(BeTrue())
		its, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
		Expect(ok).To(BeTrue())
		Expect(its).To(HaveLen(len(fake.DefaultInstanceTypes())))
	})
	It("should return a provider setter once the feed publishes its change", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		cloudProvider.SetInstanceTypesForNodeClass(nodeClass.Name, []*cloudprovider.InstanceType{fake.NewInstanceType("only")})
		its, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
		Expect(ok).To(BeTrue())
		Expect(its).To(HaveLen(1))
		Expect(its[0].Name).To(Equal("only"))
	})
	It("should call the provider's awaits once a setter's change is made, before the setter emits it", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		// The feed numbers the reconciles that read a setter's change by the count when the provider calls its await: a
		// reconcile that started before the change was made would read the instance types it replaced.
		var seen []string
		DeferCleanup(cloudProvider.AwaitInstanceTypeChanges(func(name string) func() {
			seen = lo.Map(cloudProvider.InstanceTypesForNodeClass(name), func(it *cloudprovider.InstanceType, _ int) string { return it.Name })
			return func() {}
		}))
		cloudProvider.SetInstanceTypesForNodeClass(nodeClass.Name, []*cloudprovider.InstanceType{fake.NewInstanceType("only")})
		Expect(seen).To(Equal([]string{"only"}))
		its, ok := instancetype.NodePool(s.InstanceTypes, nodePool)
		Expect(ok).To(BeTrue())
		Expect(lo.Map(its, func(it *cloudprovider.InstanceType, _ int) string { return it.Name })).To(Equal([]string{"only"}))
	})
	It("should return a write at once when the provider fails for the NodeClass, which stays unpublished", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		cloudProvider.SetErrorForNodeClass(nodeClass.Name, errors.New("unavailable"))
		start := time.Now()
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
		// Once the provider recovers, the setter returns once the NodeClass is published.
		cloudProvider.SetErrorForNodeClass(nodeClass.Name, nil)
		Expect(published(s)).To(BeTrue())
	})
	It("should return a write at once while the provider is behind the NodeClass, which stays unpublished", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		cloudProvider.SetObservedGeneration(nodeClass.Name, 0)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
		cloudProvider.ClearObservedGeneration(nodeClass.Name)
		Expect(published(s)).To(BeTrue())
	})
	It("should keep a NodeClass published once a NodePool's removal leaves it unreferenced", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(published(s)).To(BeTrue())
		ExpectDeleted(ctx, env.Client, nodePool)
		Consistently(func() bool { return published(s) }, 300*time.Millisecond).Should(BeTrue())
	})
	It("should keep the NodeClass a NodePool moves off published", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		other := test.NodeClass()
		otherRef := v1.NodeClassReference{Group: ref.Group, Kind: ref.Kind, Name: other.Name}
		ExpectApplied(ctx, env.Client, nodeClass, other, nodePool)
		Expect(published(s)).To(BeTrue())
		nodePool.Spec.Template.Spec.NodeClassRef.Name = other.Name
		ExpectApplied(ctx, env.Client, nodePool)
		e, ok := nodeclass.Get(s.NodeClasses, otherRef)
		Expect(ok).To(BeTrue())
		Expect(nodeclass.Published(e)).To(BeTrue())
		Consistently(func() bool { return published(s) }, 300*time.Millisecond).Should(BeTrue(), "the NodeClass the NodePool left stays published")
	})
	It("should return a NodeClass's write once the feed publishes it, whether or not a NodePool references it", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass)
		Expect(published(s)).To(BeTrue())
	})
	It("should build cluster state at once when the provider fails for a NodeClass no NodePool references", func() {
		cloudProvider.SetErrorForNodeClass(nodeClass.Name, errors.New("unavailable"))
		ExpectApplied(ctx, env.Client, nodeClass)
		start := time.Now()
		s := NewClusterState(ctx, env, cloudProvider)
		Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
	})
	It("should stop the instance type feed once its reconcile in flight returns, and run none after", func() {
		s := NewClusterState(ctx, env, cloudProvider, WithoutInstanceTypeFeed())
		f, stop := startInstanceTypeFeed(ctx, env, cloudProvider, s)
		DeferCleanup(stop)
		// The provider holds the reconcile that asks about the NodeClass until its ctx is done.
		DeferCleanup(cloudProvider.HoldInstanceTypes(nodeClass.Name))
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Eventually(func() uint64 { return f.started.Load() - f.returned.Load() }).Should(Equal(uint64(1)))
		Consistently(func() uint64 { return f.started.Load() - f.returned.Load() }, 100*time.Millisecond).Should(Equal(uint64(1)))
		stop()
		reconciles := f.started.Load()
		Expect(f.returned.Load()).To(Equal(reconciles), "the reconcile in flight returned")
		// Each would wake a running feed.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("after")})
		stored := nodeClass.DeepCopy()
		nodeClass.Labels = map[string]string{"changed": "true"}
		Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		Consistently(f.started.Load, time.Second).Should(Equal(reconciles))
	})
	It("should stop the instance type feed while its reconciles fail and requeue", func() {
		var names []string
		for range 10 {
			nc := test.NodeClass()
			cloudProvider.SetErrorForNodeClass(nc.Name, errors.New("unavailable"))
			ExpectApplied(ctx, env.Client, nc)
			names = append(names, nc.Name)
		}
		// stopped stops a feed, and returns whether it stopped within the timeout, so that a feed that hangs fails the
		// spec rather than hanging it.
		stopped := func(stop func()) bool {
			done := make(chan struct{})
			go func() { defer close(done); stop() }()
			select {
			case <-done:
				return true
			case <-time.After(10 * time.Second):
				return false
			}
		}
		for range 20 {
			// A feed claims its State's feed status once, so each feed runs over its own.
			s := NewClusterState(ctx, env, cloudProvider, WithoutInstanceTypeFeed())
			f, stop := startInstanceTypeFeed(ctx, env, cloudProvider, s)
			DeferCleanup(func() { stopped(stop) })
			// Wake every NodeClass while their reconciles fail, so that some are in flight and some ready as it stops.
			emitting, emitted := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(emitted)
				for {
					select {
					case <-emitting:
						return
					default:
						cloudProvider.EmitInstanceTypeChange(names[rand.Intn(len(names))]) //nolint:gosec
					}
				}
			}()
			started := f.started.Load()
			Eventually(f.started.Load).Should(BeNumerically(">", started+20))
			ok := stopped(stop)
			close(emitting)
			<-emitted
			if !ok {
				var dump strings.Builder
				_ = pprof.Lookup("goroutine").WriteTo(&dump, 2)
				Fail("the instance type feed didn't stop:\n" + dump.String())
			}
		}
	})
	It("should run no instance type feed WithoutInstanceTypeFeed", func() {
		s := NewClusterState(ctx, env, cloudProvider, WithoutInstanceTypeFeed())
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
	})
	It("should name the NodeClass, its generation and Published when a publish times out", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		f := feedOf(s)
		timeout, cancel := context.WithTimeout(ctx, 0)
		defer cancel()
		// A publish that hasn't settled since the latest reconcile started.
		err := f.await(timeout, []v1.NodeClassReference{ref}, f.started.Load())
		Expect(err).To(MatchError(ContainSubstring("NodeClass " + nodeClass.Name + " (generation 1, Published 1)")))
	})
})
