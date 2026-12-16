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
	"sigs.k8s.io/karpenter/pkg/cloudprovider/offering"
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

// Each spec builds cluster state over its own provider without the env-run NodeClass controller, so that the only
// controller that hands the provider's offering source NodeClasses is the one the spec runs.
var _ = BeforeEach(func() {
	provider = newRecordingProvider()
	s = NewClusterState(ctx, env, provider, WithoutInstanceTypeFeed())
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})

// recordingProvider is the fake provider with an offering source of its own, which counts each resolution by NodeClass
// name and resolves the instance types the spec sets for the name, or err, or, with resolve set, what resolve does, or
// else the provider's default instance types.
type recordingProvider struct {
	*fake.CloudProvider
	offerings *offering.Source
	mu        sync.Mutex
	asked     map[string]int
	items     map[string][]*cloudprovider.InstanceType
	err       error
	// observed, when set, is the generation of a NodeClass the provider resolves its instance types as reflecting, as a
	// provider that hasn't observed a NodeClass's spec yet.
	observed *int64
	// resolve, when set, resolves every NodeClass in the provider's place.
	resolve offering.Resolve
}

func newRecordingProvider() *recordingProvider {
	p := &recordingProvider{CloudProvider: cloudProvider, asked: map[string]int{}, items: map[string][]*cloudprovider.InstanceType{}}
	p.offerings = offering.NewSource(p.resolveNodeClass)
	return p
}

func (p *recordingProvider) Offerings() cloudprovider.OfferingSource { return p.offerings }

func (p *recordingProvider) resolveNodeClass(ctx context.Context, nodeClass client.Object) (cloudprovider.InstanceTypes, int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asked[nodeClass.GetName()]++
	if p.resolve != nil {
		return p.resolve(ctx, nodeClass)
	}
	if p.err != nil {
		return nil, 0, p.err
	}
	observed := nodeClass.GetGeneration()
	if p.observed != nil {
		observed = *p.observed
	}
	items, ok := p.items[nodeClass.GetName()]
	if !ok {
		items = fake.DefaultInstanceTypes()
	}
	return items, observed, nil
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

// readiness is the readiness of the instance types of the NodeClass named name in s.
func readiness(name string) instancetype.Readiness {
	return instancetype.ReadinessOf(s.InstanceTypes, refOf(name))
}

// resolvedGeneration is the generation of the NodeClass named name its status in s was resolved at.
func resolvedGeneration(name string) int64 {
	st, _ := s.InstanceTypes.Statuses.Get(refOf(name))
	return st.Object.Generation
}

// instanceTypeNames are the names of the NodeClass's instance types s holds, synced or not.
func instanceTypeNames(name string) []string {
	var names []string
	for k, e := range s.InstanceTypes.InstanceTypes.List() {
		if k.NodeClass == refOf(name) && e.Object != nil {
			names = append(names, k.InstanceType)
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

var _ = Describe("Controller", func() {
	var nodeClass *v1alpha1.TestNodeClass
	var feed *instancetype.Controller
	BeforeEach(func() {
		nodeClass = test.NodeClass()
		feed = instancetype.NewController(provider.Offerings(), s.NodeClasses)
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
			Eventually(func() instancetype.Readiness { return readiness(nodeClass.Name) }).Should(Equal(instancetype.Current))
			Expect(instanceTypeNames(nodeClass.Name)).To(HaveLen(len(fake.DefaultInstanceTypes())))

			// A NodePool coming to reference it asks nothing more of the provider.
			asked := provider.askedFor(nodeClass.Name)
			ExpectApplied(ctx, env.Client, nodePoolFor(nodeClass.Name))
			Consistently(func() int { return provider.askedFor(nodeClass.Name) }, 300*time.Millisecond).Should(Equal(asked))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
		})
		It("should republish a NodeClass whose spec changes, at its new generation", func() {
			ExpectApplied(ctx, env.Client, nodeClass, nodePoolFor(nodeClass.Name))
			start()
			Eventually(func() instancetype.Readiness { return readiness(nodeClass.Name) }).Should(Equal(instancetype.Current))
			generation := nodeClass.Generation

			provider.set(nodeClass.Name, fake.NewInstanceType("changed"))
			nodeClass.Spec.Tags = map[string]string{"changed": "true"}
			ExpectApplied(ctx, env.Client, nodeClass)
			Expect(nodeClass.Generation).To(BeNumerically(">", generation))
			Eventually(func(g Gomega) {
				g.Expect(resolvedGeneration(nodeClass.Name)).To(Equal(nodeClass.Generation))
				g.Expect(instanceTypeNames(nodeClass.Name)).To(ConsistOf("changed"))
			}).Should(Succeed())
		})
		It("should republish the NodeClass the provider's offering source refreshes, and ask nothing about another", func() {
			other := test.NodeClass()
			ExpectApplied(ctx, env.Client, nodeClass, other, nodePoolFor(nodeClass.Name), nodePoolFor(other.Name))
			start()
			Eventually(func() bool {
				return readiness(nodeClass.Name) == instancetype.Current && readiness(other.Name) == instancetype.Current
			}).Should(BeTrue())

			// The NodeClasses hold still: only the provider's own refresh resolves the NodeClass again, and the store
			// holds what it resolved once the refresh returns.
			provider.set(nodeClass.Name, fake.NewInstanceType("refreshed"))
			provider.set(other.Name, fake.NewInstanceType("refreshed"))
			asked := provider.askedFor(other.Name)
			Expect(provider.offerings.Refresh(ctx, refOf(nodeClass.Name))).To(Succeed())
			Expect(instanceTypeNames(nodeClass.Name)).To(ConsistOf("refreshed"))
			Consistently(func() int { return provider.askedFor(other.Name) }, 300*time.Millisecond).Should(Equal(asked),
				"a refresh of one NodeClass resolves only it")
			Expect(instanceTypeNames(other.Name)).To(HaveLen(len(fake.DefaultInstanceTypes())))
		})
		It("should keep a NodeClass's instance types published once no NodePool references it, and drop them once it's deleted", func() {
			nodePool := nodePoolFor(nodeClass.Name)
			ExpectApplied(ctx, env.Client, nodeClass, nodePool)
			start()
			Eventually(func() instancetype.Readiness { return readiness(nodeClass.Name) }).Should(Equal(instancetype.Current))

			ExpectDeleted(ctx, env.Client, nodePool)
			Consistently(func(g Gomega) {
				g.Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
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
		})
		It("should hand the provider every NodeClass, referenced or not, without polling, and not one that's gone", func() {
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))

			unreferenced := test.NodeClass()
			ExpectApplied(ctx, env.Client, unreferenced)
			held(unreferenced.Name)
			Expect(lo.Must(feed.Reconcile(ctx, request(unreferenced.Name)))).To(Equal(reconcile.Result{}))
			Expect(provider.askedFor(unreferenced.Name)).To(Equal(1))
			Expect(readiness(unreferenced.Name)).To(Equal(instancetype.Current))
			Expect(lo.Must(feed.Reconcile(ctx, request("gone")))).To(Equal(reconcile.Result{}))
			Expect(provider.askedFor("gone")).To(BeZero())
		})
		It("should publish an empty set, and its status at the NodeClass's generation", func() {
			provider.set(nodeClass.Name)
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
			Expect(resolvedGeneration(nodeClass.Name)).To(Equal(nodeClass.Generation))
			Expect(instanceTypeNames(nodeClass.Name)).To(BeEmpty())
		})
		It("should leave a NodeClass failed, not pending, when the provider errors", func() {
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Pending))
			provider.err = errors.New("unavailable")
			_, err := feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(err).To(HaveOccurred())
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Failed))
		})
		It("should leave a NodeClass failed, not pending, when the provider is behind its generation, and requeue it without an error", func() {
			provider.observed = new(nodeClass.Generation - 1)
			result, err := feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(err).ToNot(HaveOccurred(), "a lagging provider is no failure")
			Expect(result.Requeue).To(BeTrue()) //nolint:staticcheck // the controller asks again with backoff
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Failed))
			st, _ := s.InstanceTypes.Statuses.Get(refOf(nodeClass.Name))
			Expect(st.Object.Generation).To(Equal(nodeClass.Generation))
			Expect(st.Object.ObservedGeneration).To(Equal(nodeClass.Generation - 1))
			Expect(st.Object.Failed()).To(BeFalse())

			provider.observed = nil
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
		})
		It("should bound the provider's ask by Timeout, and leave a NodeClass failed, not pending, when it times out", func() {
			var observed atomic.Pointer[time.Time]
			provider.resolve = func(ctx context.Context, _ client.Object) (cloudprovider.InstanceTypes, int64, error) {
				if deadline, ok := ctx.Deadline(); ok {
					observed.Store(&deadline)
				}
				return nil, 0, context.DeadlineExceeded
			}
			_, err := feed.Reconcile(ctx, request(nodeClass.Name))
			after := time.Now()
			Expect(err).To(MatchError(context.DeadlineExceeded))
			deadline := observed.Load()
			Expect(deadline).ToNot(BeNil(), "the ask's context has a deadline")
			Expect(deadline.Sub(after)).To(BeNumerically("<=", instancetype.Timeout), "the deadline is at most Timeout away")
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Failed))
		})
		It("should read a failed NodeClass as pending again once its generation moves past the attempt", func() {
			provider.err = errors.New("unavailable")
			_, _ = feed.Reconcile(ctx, request(nodeClass.Name))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Failed))
			nodeClass.Spec.Tags = map[string]string{"changed": "true"}
			ExpectApplied(ctx, env.Client, nodeClass)
			Eventually(func() instancetype.Readiness { return readiness(nodeClass.Name) }).Should(Equal(instancetype.Pending))
			provider.err = nil
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
		})
		It("should read a NodeClass that's gone as Missing, never Current, while it drops the entries", func() {
			lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Current))
			ExpectDeleted(ctx, env.Client, nodeClass)
			Eventually(func() bool { _, ok := nodeclass.Get(s.NodeClasses, refOf(nodeClass.Name)); return ok }).Should(BeFalse())

			var drops, currentAtDrop atomic.Int64
			var mu sync.Mutex
			held := len(instanceTypeNames(nodeClass.Name))
			stop := statetest.Notified(state.WakeSource(nil, s.InstanceTypes.InstanceTypes.Source(nil)), func(reconcile.Request) {
				mu.Lock()
				defer mu.Unlock()
				n := len(instanceTypeNames(nodeClass.Name))
				if n >= held {
					held = n
					return
				}
				held = n
				drops.Add(1)
				if readiness(nodeClass.Name) == instancetype.Current {
					currentAtDrop.Add(1)
				}
			})
			defer stop()
			Expect(lo.Must(feed.Reconcile(ctx, request(nodeClass.Name)))).To(Equal(reconcile.Result{}))
			Expect(drops.Load()).To(BeNumerically(">", 0))
			Expect(currentAtDrop.Load()).To(BeZero(), "no reader reads the NodeClass Current without its entries")
			Expect(readiness(nodeClass.Name)).To(Equal(instancetype.Missing))
			Expect(instanceTypeNames(nodeClass.Name)).To(BeEmpty())
		})
	})
})
