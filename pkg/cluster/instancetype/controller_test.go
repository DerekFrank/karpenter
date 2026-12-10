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

package instancetype_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"github.com/awslabs/operatorpkg/object"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	ctx           context.Context
	env           *test.Environment
	cloudProvider *fake.CloudProvider
	provider      *recordingProvider
	s             cluster.State
)

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controllers/NodeClass/InstanceTypes")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

// Each spec builds cluster state without the env-run instance type feed, so that the only writer of the instance
// types is the feed the spec runs.
var _ = BeforeEach(func() {
	provider = &recordingProvider{CloudProvider: cloudProvider, asked: map[string]int{}, items: map[string][]*cloudprovider.InstanceType{}}
	s = NewClusterState(ctx, env, provider, WithoutInstanceTypeFeed())
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})

// recordingProvider is the fake provider, guarded for a feed running under a manager: it counts each ask by NodeClass
// name and returns the instance types the spec sets for the name, at the generation it's passed, or err, or the
// provider's default instance types.
type recordingProvider struct {
	*fake.CloudProvider
	mu    sync.Mutex
	asked map[string]int
	items map[string][]*cloudprovider.InstanceType
	err   error
	// override, when set, answers every ask in its place, for a spec of a provider the feed can't be rebuilt over: the
	// feed claims the NodeClasses' feed status once per cluster state.
	override cloudprovider.CloudProvider
}

func (p *recordingProvider) InstanceTypes(ctx context.Context, nodeClass client.Object) (cloudprovider.InstanceTypeSet, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asked[nodeClass.GetName()]++
	if p.override != nil {
		return p.override.InstanceTypes(ctx, nodeClass)
	}
	if p.err != nil {
		return cloudprovider.InstanceTypeSet{}, p.err
	}
	items, ok := p.items[nodeClass.GetName()]
	if !ok {
		items = fake.DefaultInstanceTypes()
	}
	return cloudprovider.InstanceTypeSet{Items: items, ObservedGeneration: nodeClass.GetGeneration()}, nil
}

func (p *recordingProvider) askedFor(name string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.asked[name]
}

func (p *recordingProvider) set(name string, items ...*cloudprovider.InstanceType) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.items[name] = items
}

// timingOutProvider times out every ask, once it's seen the feed bound the ask's context by Timeout.
type timingOutProvider struct {
	cloudprovider.CloudProvider
	deadline atomic.Pointer[time.Time]
}

func (p *timingOutProvider) InstanceTypes(ctx context.Context, _ client.Object) (cloudprovider.InstanceTypeSet, error) {
	if deadline, ok := ctx.Deadline(); ok {
		p.deadline.Store(&deadline)
	}
	return cloudprovider.InstanceTypeSet{}, context.DeadlineExceeded
}

// refOf is the reference to the TestNodeClass named name.
func refOf(name string) v1.NodeClassReference {
	return v1.NodeClassReference{Group: object.GVK(&v1alpha1.TestNodeClass{}).Group, Kind: object.GVK(&v1alpha1.TestNodeClass{}).Kind, Name: name}
}

// nodePoolFor is a NodePool that references the TestNodeClass named name.
func nodePoolFor(name string) *v1.NodePool {
	return test.NodePool(v1.NodePool{Spec: v1.NodePoolSpec{Template: v1.NodeClaimTemplate{Spec: v1.NodeClaimTemplateSpec{NodeClassRef: &v1.NodeClassReference{
		Group: object.GVK(&v1alpha1.TestNodeClass{}).Group, Kind: object.GVK(&v1alpha1.TestNodeClass{}).Kind, Name: name,
	}}}}})
}

// feedStatus is the feed's status of the NodeClass named name in s.
func feedStatus(name string) nodeclass.FeedStatus {
	return nodeclass.FeedStatusOf(nodeclass.Get(s.NodeClasses, refOf(name)))
}

// instanceTypeNames are the names of the NodeClass's instance types s holds, synced or not.
func instanceTypeNames(name string) []string {
	var names []string
	for k, e := range s.InstanceTypes.InstanceTypes.List() {
		if k.NodeClass == refOf(name) && e.Object.InstanceType != nil {
			names = append(names, k.Name)
		}
	}
	return names
}

// held waits for s to hold the NodeClass named name.
func held(name string) {
	GinkgoHelper()
	Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, refOf(name)); return ok }).Should(BeTrue())
}

func request(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}
}

var _ = Describe("Feed", func() {
	var nodeClass *v1alpha1.TestNodeClass
	var feed *instancetype.Controller
	BeforeEach(func() {
		nodeClass = test.NodeClass()
		feed = instancetype.NewController(provider, s.NodeClasses, s.InstanceTypes)
	})

	Context("Under a manager", func() {
		// start runs the feed, with its real sources, on a manager that runs s's stores and hydrators, as
		// State.RegisterHydrators registers the feed.
		start := func() {
			GinkgoHelper()
			m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
				Scheme:     scheme.Scheme,
				Metrics:    metricsserver.Options{BindAddress: "0"},
				Controller: config.Controller{SkipNameValidation: new(true)},
			})
			Expect(err).ToNot(HaveOccurred())
			Expect(s.RegisterHydrators(ctx, m)).To(Succeed())
			started, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				Expect(m.Start(started)).To(Succeed())
			}()
			DeferCleanup(func() {
				stop()
				Eventually(done, 10*time.Second).Should(BeClosed())
			})
		}
		It("should publish a NodeClass no NodePool references", func() {
			ExpectApplied(ctx, env.Client, nodeClass)
			start()
			Eventually(func() nodeclass.FeedStatus { return feedStatus(nodeClass.Name) }).Should(Equal(nodeclass.FeedPublished))
			Expect(instanceTypeNames(nodeClass.Name)).To(HaveLen(len(fake.DefaultInstanceTypes())))

			// A NodePool coming to reference it asks nothing more of the provider.
			asked := provider.askedFor(nodeClass.Name)
			ExpectApplied(ctx, env.Client, nodePoolFor(nodeClass.Name))
			Consistently(func() int { return provider.askedFor(nodeClass.Name) }, 300*time.Millisecond).Should(Equal(asked))
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPublished))
		})
		It("should republish a NodeClass whose spec changes, at its new generation", func() {
			ExpectApplied(ctx, env.Client, nodeClass, nodePoolFor(nodeClass.Name))
			start()
			Eventually(func() nodeclass.FeedStatus { return feedStatus(nodeClass.Name) }).Should(Equal(nodeclass.FeedPublished))
			generation := nodeClass.Generation

			provider.set(nodeClass.Name, fake.NewInstanceType("changed"))
			nodeClass.Spec.Tags = map[string]string{"changed": "true"}
			ExpectApplied(ctx, env.Client, nodeClass)
			Expect(nodeClass.Generation).To(BeNumerically(">", generation))
			Eventually(func(g Gomega) {
				e, _ := nodeclass.Get(s.NodeClasses, refOf(nodeClass.Name))
				g.Expect(nodeclass.ProgressOf(e).Published).To(Equal(nodeClass.Generation))
				g.Expect(instanceTypeNames(nodeClass.Name)).To(ConsistOf("changed"))
			}).Should(Succeed())
		})
		It("should recompute the NodeClass the provider's change source names, and every NodeClass for an empty name", func() {
			other := test.NodeClass()
			ExpectApplied(ctx, env.Client, nodeClass, other, nodePoolFor(nodeClass.Name), nodePoolFor(other.Name))
			start()
			Eventually(func() bool {
				return feedStatus(nodeClass.Name) == nodeclass.FeedPublished && feedStatus(other.Name) == nodeclass.FeedPublished
			}).Should(BeTrue())

			// The NodeClasses hold still: only the provider's change source wakes the feed.
			provider.set(nodeClass.Name, fake.NewInstanceType("by-name"))
			provider.set(other.Name, fake.NewInstanceType("by-name"))
			asked := provider.askedFor(other.Name)
			cloudProvider.EmitInstanceTypeChange(nodeClass.Name)
			Eventually(func() []string { return instanceTypeNames(nodeClass.Name) }).Should(ConsistOf("by-name"))
			Consistently(func() int { return provider.askedFor(other.Name) }, 300*time.Millisecond).Should(Equal(asked),
				"a change naming one NodeClass recomputes only it")

			provider.set(nodeClass.Name, fake.NewInstanceType("every"))
			provider.set(other.Name, fake.NewInstanceType("every"))
			cloudProvider.EmitInstanceTypeChange("")
			Eventually(func() []string { return instanceTypeNames(nodeClass.Name) }).Should(ConsistOf("every"))
			Eventually(func() []string { return instanceTypeNames(other.Name) }).Should(ConsistOf("every"))
		})
		It("should keep a NodeClass's instance types published once no NodePool references it, and drop them once it's deleted", func() {
			nodePool := nodePoolFor(nodeClass.Name)
			ExpectApplied(ctx, env.Client, nodeClass, nodePool)
			start()
			Eventually(func() nodeclass.FeedStatus { return feedStatus(nodeClass.Name) }).Should(Equal(nodeclass.FeedPublished))

			ExpectDeleted(ctx, env.Client, nodePool)
			Consistently(func(g Gomega) {
				g.Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPublished))
				g.Expect(instanceTypeNames(nodeClass.Name)).To(HaveLen(len(fake.DefaultInstanceTypes())))
			}, 300*time.Millisecond).Should(Succeed())

			ExpectDeleted(ctx, env.Client, nodeClass)
			Eventually(func() []string { return instanceTypeNames(nodeClass.Name) }).Should(BeEmpty())
		})
	})

	Context("Reconcile", func() {
		var nodePool *v1.NodePool
		BeforeEach(func() {
			nodePool = nodePoolFor(nodeClass.Name)
			ExpectApplied(ctx, env.Client, nodeClass, nodePool)
			held(nodeClass.Name)
			// The feed claims the NodeClasses' feed status in its Register, which the manager doesn't run here.
			Expect(test.RegisterUnstarted(ctx, feed)).To(Succeed())
		})
		It("should ask about and poll every NodeClass, referenced or not, and not one that's gone", func() {
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))

			unreferenced := test.NodeClass()
			ExpectApplied(ctx, env.Client, unreferenced)
			held(unreferenced.Name)
			Expect(lo.Must(feed.Reconcile(ctx, request(unreferenced.Name)))).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))
			Expect(provider.askedFor(unreferenced.Name)).To(Equal(1))
			Expect(feedStatus(unreferenced.Name)).To(Equal(nodeclass.FeedPublished))
			Expect(lo.Must(feed.Reconcile(ctx, request("gone")))).To(Equal(reconcile.Result{}))
			Expect(provider.askedFor("gone")).To(BeZero())
		})
		It("should publish an empty set, and record it attempted", func() {
			provider.set(nodeClass.Name)
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPublished))
			e, _ := nodeclass.Get(s.NodeClasses, refOf(nodeClass.Name))
			Expect(nodeclass.ProgressOf(e).Attempted).To(Equal(nodeClass.Generation))
			Expect(instanceTypeNames(nodeClass.Name)).To(BeEmpty())
		})
		It("should leave a NodeClass failed, not pending, when the provider errors", func() {
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPending))
			provider.err = errors.New("unavailable")
			_, err := feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(err).To(HaveOccurred())
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedFailed))
		})
		It("should leave a NodeClass failed, not pending, when the provider is behind its generation", func() {
			cloudProvider.SetObservedGeneration(nodeClass.Name, nodeClass.Generation-1)
			provider.override = cloudProvider
			result, err := feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(err).ToNot(HaveOccurred())
			Expect(result.Requeue).To(BeTrue()) //nolint:staticcheck // the feed requeues with backoff
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedFailed))
		})
		It("should bound the provider's ask by Timeout, and leave a NodeClass failed, not pending, when it times out", func() {
			timingOut := &timingOutProvider{CloudProvider: cloudProvider}
			provider.override = timingOut
			_, err := feed.Reconcile(ctx, request(nodeClass.Name))
			after := time.Now()
			Expect(err).To(MatchError(context.DeadlineExceeded))
			deadline := timingOut.deadline.Load()
			Expect(deadline).ToNot(BeNil(), "the ask's context has a deadline")
			Expect(deadline.Sub(after)).To(BeNumerically("<=", instancetype.Timeout), "the deadline is at most Timeout away")
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedFailed))
		})
		It("should read a failed NodeClass as pending again once its generation moves past the attempt", func() {
			provider.err = errors.New("unavailable")
			_, _ = feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedFailed))
			nodeClass.Spec.Tags = map[string]string{"changed": "true"}
			ExpectApplied(ctx, env.Client, nodeClass)
			Eventually(func() nodeclass.FeedStatus { return feedStatus(nodeClass.Name) }).Should(Equal(nodeclass.FeedPending))
			provider.err = nil
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{RequeueAfter: instancetype.Resync}))
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPublished))
		})
		It("should clear the published generation of a NodeClass that's gone before it drops the entries", func() {
			lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))
			Expect(feedStatus(nodeClass.Name)).To(Equal(nodeclass.FeedPublished))
			ExpectDeleted(ctx, env.Client, nodeClass)
			Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, refOf(nodeClass.Name)); return ok }).Should(BeFalse())

			var drops, publishedAtDrop atomic.Int64
			var mu sync.Mutex
			held := len(instanceTypeNames(nodeClass.Name))
			stop := statetest.Notified(state.Wake(nil, s.InstanceTypes.InstanceTypes.Source(nil)), func(reconcile.Request) {
				mu.Lock()
				defer mu.Unlock()
				n := len(instanceTypeNames(nodeClass.Name))
				if n >= held {
					held = n
					return
				}
				held = n
				drops.Add(1)
				if e, _ := nodeclass.Get(s.NodeClasses, refOf(nodeClass.Name), client.UnsafeDisableDeepCopy); nodeclass.ProgressOf(e).Published != 0 {
					publishedAtDrop.Add(1)
				}
			})
			defer stop()
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))
			Expect(drops.Load()).To(BeNumerically(">", 0))
			Expect(publishedAtDrop.Load()).To(BeZero(), "no reader sees the published generation without its entries")
			Expect(instanceTypeNames(nodeClass.Name)).To(BeEmpty())
		})
	})

	Context("Change queue", func() {
		It("should add an empty-name request as each NodeClass, by Add, AddAfter and AddRateLimited", func() {
			other := test.NodeClass()
			ExpectApplied(ctx, env.Client, nodeClass, other)
			Eventually(func() int {
				n := 0
				for range nodeclass.List(s.NodeClasses) {
					n++
				}
				return n
			}).Should(Equal(2))
			names := func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []string {
				var names []string
				for q.Len() > 0 {
					r, _ := q.Get()
					q.Done(r)
					q.Forget(r)
					names = append(names, r.Name)
				}
				return names
			}
			for _, add := range []func(workqueue.TypedRateLimitingInterface[reconcile.Request]){
				func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) { q.Add(reconcile.Request{}) },
				func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					q.AddAfter(reconcile.Request{}, time.Millisecond)
				},
				func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) { q.AddRateLimited(reconcile.Request{}) },
			} {
				queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
				add(instancetype.EveryNodeClassQueue(queue, s.NodeClasses))
				Eventually(queue.Len).Should(Equal(2))
				Expect(names(queue)).To(ConsistOf(nodeClass.Name, other.Name))
				queue.ShutDown()
			}
			queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(queue.ShutDown)
			instancetype.EveryNodeClassQueue(queue, s.NodeClasses).Add(request(nodeClass.Name))
			Expect(names(queue)).To(ConsistOf(nodeClass.Name), "a named request is added as it is")
		})
	})
})
