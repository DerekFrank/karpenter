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

package cluster

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/clusterwide"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/state"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"

	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
)

// healthNode is a Node cluster state tracks, labeled with nodePool unless it's empty.
func healthNode(name, nodePool string, bad bool) *corev1.Node {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: k8stypes.UID("uid-" + name), ResourceVersion: "1", Labels: map[string]string{corev1.LabelInstanceTypeStable: "small"}},
		Spec:       corev1.NodeSpec{ProviderID: "fake://" + name},
	}
	if nodePool != "" {
		node.Labels[v1.NodePoolLabelKey] = nodePool
	}
	if bad {
		node.Status.Conditions = []corev1.NodeCondition{{Type: "BadNode", Status: corev1.ConditionFalse}}
	}
	return node
}

// legacyHealth is the node health counts a controller derives with its own unhealthy func, per NodePool and across the
// cluster, as legacy repair's Register does.
type legacyHealth struct {
	s         State
	nodePools *clusternode.Unhealthy[string]
	cluster   *clusternode.Unhealthy[clusterwide.Cluster]
}

func deriveLegacyHealth(unhealthy func(*corev1.Node) bool, ctx context.Context, opts ...option.Function[Options]) legacyHealth {
	s := newSuiteState(ctx, append(opts, WithLegacyNodeHealth(unhealthy))...)
	return legacyHealth{s: s, nodePools: s.NodePoolsUnhealthy, cluster: s.ClusterUnhealthy}
}

func (h legacyHealth) NodePool(name string) clusternode.Counts {
	return state.DerivedOf(h.s.NodePools.Reader, name).LegacyNodeHealth
}
func (h legacyHealth) Cluster() clusternode.Counts {
	return state.DerivedOf(h.s.Cluster.Reader, clusterwide.TheCluster).NodeHealth
}

// start starts both counts' sources on queue, and waits for them to sync.
func (h legacyHealth) start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request], enqueue func(*corev1.Node) bool) {
	GinkgoHelper()
	for _, src := range []source.SyncingSource{h.nodePools.Source(enqueue), h.cluster.Source(enqueue)} {
		Expect(src.Start(ctx, queue)).To(Succeed())
		Expect(src.WaitForSync(ctx)).To(Succeed())
	}
}

var _ = Describe("NodeHealth", func() {
	// suiteNode is healthNode as the suite writes it through env.Client, which assigns its UID and resourceVersion.
	suiteNode := func(name, nodePool string, bad bool) *corev1.Node {
		node := healthNode(name, nodePool, bad)
		node.UID, node.ResourceVersion = "", ""
		return node
	}
	// nodePools applies a NodePool of each name: a NodePool's counts notify their Source only while it exists.
	nodePools := func(names ...string) {
		GinkgoHelper()
		for _, name := range names {
			apply(test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: name}}))
		}
	}

	It("should count Nodes per NodePool", func() {
		s := newSuiteState(testContext(), WithRepairPolicyMatcher(testMatcher()))
		nodePools := s.NodePools
		apply(
			suiteNode("a-1", "a", true), suiteNode("a-2", "a", false), suiteNode("a-3", "a", false),
			suiteNode("b-1", "b", true),
			// An unmanaged Node counts toward no NodePool.
			suiteNode("unmanaged", "", true),
		)
		// A NodeClaim without a Node isn't a node yet.
		apply(test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "launching", Labels: map[string]string{v1.NodePoolLabelKey: "a"}},
			Status:     v1.NodeClaimStatus{ProviderID: "fake://launching"},
		}))

		health := func(name string) func() clusternode.Counts {
			return func() clusternode.Counts { return state.DerivedOf(nodePools.Reader, name).NodeHealth }
		}
		Eventually(health("a")).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 1}))
		Eventually(health("b")).Should(Equal(clusternode.Counts{Nodes: 1, Unhealthy: 1}))
		Expect(state.DerivedOf(nodePools.Reader, "missing").NodeHealth).To(Equal(clusternode.Counts{}))

		// A Node that recovers stops counting as unhealthy.
		apply(suiteNode("a-1", "a", false))
		Eventually(health("a")).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 0}))
		// A Node that moves between NodePools moves its count.
		b1 := suiteNode("b-1", "a", true)
		apply(b1)
		Eventually(health("a")).Should(Equal(clusternode.Counts{Nodes: 4, Unhealthy: 1}))
		Eventually(health("b")).Should(Equal(clusternode.Counts{}))

		// A Node that's gone stops counting, and a NodePool without Nodes leaves nothing behind.
		remove(b1)
		Eventually(func() nodepool.Derived {
			e, _ := nodePools.Get("b")
			return e.Derived
		}).Should(BeZero(), "NodePool b has fields after its last Node went")
		Eventually(health("a")).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 0}))
	})
	It("should enqueue the unhealthy Nodes counted where the counts change, with Source", func() {
		h := deriveLegacyHealth(func(node *corev1.Node) bool { return len(node.Status.Conditions) != 0 }, testContext())
		nodePools("a", "b")
		apply(suiteNode("a-1", "a", true), suiteNode("a-2", "a", true), suiteNode("a-3", "a", false), suiteNode("b-1", "b", true))
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		ctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		h.start(ctx, queue, nil)
		drain := func() []string {
			var names []string
			for queue.Len() > 0 {
				req, _ := queue.Get()
				names = append(names, req.Name)
				queue.Done(req)
			}
			return names
		}
		// The Source enqueues the unhealthy Nodes of each key's counts once as it starts, as a store's Source does.
		var started []string
		Eventually(func() []string {
			started = append(started, drain()...)
			return lo.Uniq(started)
		}).Should(ConsistOf("a-1", "a-2", "b-1"))
		Consistently(drain).Should(BeEmpty(), "want nothing more until the counts change")

		// a-1 recovering changes NodePool a's counts and the cluster's: the unhealthy Nodes of each are enqueued.
		apply(suiteNode("a-1", "a", false))
		var woken []string
		Eventually(func() []string {
			woken = append(woken, drain()...)
			return woken
		}).Should(ConsistOf("a-2", "b-1"))

		// A Node's change that leaves the counts as they were enqueues nothing.
		updated := suiteNode("a-3", "a", false)
		updated.Annotations = map[string]string{"changed": "true"}
		apply(updated)
		Expect(drain()).To(BeEmpty())
	})
	It("should enqueue only the Nodes enqueue accepts, and count every Node", func() {
		h := deriveLegacyHealth(func(node *corev1.Node) bool { return len(node.Status.Conditions) != 0 }, testContext())
		nodePools("a")
		foreign := suiteNode("a-1", "a", true)
		foreign.Labels["foreign"] = "true"
		apply(foreign, suiteNode("a-2", "a", true), suiteNode("a-3", "a", false))
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		ctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		h.start(ctx, queue, func(node *corev1.Node) bool { return node.Labels["foreign"] == "" })

		// a-3 turning unhealthy changes NodePool a's counts and the cluster's, which count the foreign a-1: the unhealthy
		// Nodes enqueue accepts are enqueued, and a-1 isn't.
		apply(suiteNode("a-3", "a", true))
		Eventually(func() clusternode.Counts { return h.NodePool("a") }).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 3}))
		Eventually(h.Cluster).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 3}))
		var woken []string
		Eventually(func() []string {
			for queue.Len() > 0 {
				req, _ := queue.Get()
				woken = append(woken, req.Name)
				queue.Done(req)
			}
			return lo.Uniq(woken)
		}).Should(ConsistOf("a-2", "a-3"))
		Expect(woken).ToNot(ContainElement("a-1"))
	})
	It("should enqueue only the unhealthy Nodes counted where the counts change, without reading the other Nodes", func() {
		var mu sync.Mutex
		var read []string
		h := deriveLegacyHealth(func(node *corev1.Node) bool {
			mu.Lock()
			defer mu.Unlock()
			read = append(read, node.Name)
			return len(node.Status.Conditions) != 0
		}, testContext())

		nodePools("a", "b", "c")
		apply(suiteNode("a-1", "a", true), suiteNode("a-2", "a", true), suiteNode("b-1", "b", true), suiteNode("c-1", "c", true))
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		ctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		h.start(ctx, queue, nil)
		// The Source enqueues the unhealthy Nodes of each key's counts once as it starts, as a store's Source does.
		var started []string
		Eventually(func() []string {
			for queue.Len() > 0 {
				req, _ := queue.Get()
				started = append(started, req.Name)
				queue.Done(req)
			}
			return lo.Uniq(started)
		}).Should(ConsistOf("a-1", "a-2", "b-1", "c-1"))
		mu.Lock()
		read = nil
		mu.Unlock()

		// a-1 moving to NodePool b changes the counts of NodePools a and b, and leaves the cluster's: their unhealthy
		// Nodes are enqueued, and NodePool c's aren't.
		apply(suiteNode("a-1", "b", true))
		var names []string
		Eventually(func() []string {
			for queue.Len() > 0 {
				req, _ := queue.Get()
				names = append(names, req.Name)
				queue.Done(req)
			}
			return names
		}).Should(ConsistOf("a-1", "a-2", "b-1"))
		mu.Lock()
		defer mu.Unlock()
		Expect(read).To(HaveEach("a-1"), "read Nodes that didn't change")
	})
	It("should derive node health that counts with its own predicate and the Nodes already held", func() {
		apply(suiteNode("a-1", "a", true), suiteNode("a-2", "a", false))
		// Unhealthy here is a Node without the BadNode condition, the opposite of the matcher's.
		h := deriveLegacyHealth(func(node *corev1.Node) bool { return len(node.Status.Conditions) == 0 }, testContext(), WithRepairPolicyMatcher(testMatcher()))
		s := h.s
		Expect(h.NodePool("a")).To(Equal(clusternode.Counts{Nodes: 2, Unhealthy: 1}))
		apply(suiteNode("a-3", "a", false))
		Eventually(func() clusternode.Counts { return h.NodePool("a") }).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 2}))
		Eventually(func() clusternode.Counts { return state.DerivedOf(s.NodePools.Reader, "a").NodeHealth }).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 1}))
		Eventually(h.Cluster).Should(Equal(clusternode.Counts{Nodes: 3, Unhealthy: 2}))
	})
	// Writers race through env.Client, creating, changing and removing Nodes under a few names, and the counts settle
	// on a recount of the Node store.
	It("should converge after concurrent changes", func() {
		c := newSuiteState(testContext(), WithRepairPolicyMatcher(testMatcher()))
		pools := []string{"", "a", "b", "c"}
		// put creates or updates the Node, labels then conditions, retrying while another writer races it.
		put := func(node *corev1.Node) error {
			raced := func(err error) bool {
				return apierrors.IsConflict(err) || apierrors.IsNotFound(err) || apierrors.IsAlreadyExists(err)
			}
			return retry.OnError(wait.Backoff{Steps: 50, Duration: 5 * time.Millisecond, Factor: 1.2, Cap: 100 * time.Millisecond}, raced, func() error {
				current := &corev1.Node{}
				next := node.DeepCopy()
				if err := env.Client.Get(context.Background(), client.ObjectKeyFromObject(node), current); err != nil {
					if !apierrors.IsNotFound(err) {
						return err
					}
					if err := env.Client.Create(context.Background(), next); err != nil {
						return err
					}
				} else {
					next.ResourceVersion = current.ResourceVersion
					if err := env.Client.Update(context.Background(), next); err != nil {
						return err
					}
				}
				next.Status = node.Status
				return env.Client.Status().Update(context.Background(), next)
			})
		}
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Go(func() {
				defer GinkgoRecover()
				r := rand.New(rand.NewPCG(uint64(w), 1)) //nolint:gosec // a seeded source makes failures reproducible
				for range 25 {
					name := fmt.Sprintf("node-%d", r.IntN(12))
					if r.IntN(4) == 0 {
						remove(suiteNode(name, "", false))
						continue
					}
					Expect(put(suiteNode(name, pools[r.IntN(len(pools))], r.IntN(2) == 0))).To(Succeed())
				}
			})
		}
		wg.Wait()
		Eventually(func(g Gomega) {
			want := map[string]clusternode.Counts{}
			for _, e := range c.Nodes.List() {
				node := e.Object
				bad := len(c.RepairPolicyMatcher.Match(node)) > 0
				name := node.Labels[v1.NodePoolLabelKey]
				if name == "" {
					continue
				}
				counts := want[name]
				counts.Nodes++
				counts.Unhealthy += lo.Ternary(bad, 1, 0)
				want[name] = counts
			}
			got := map[string]clusternode.Counts{}
			for _, name := range pools[1:] {
				if health := state.DerivedOf(c.NodePools.Reader, name).NodeHealth; health != (clusternode.Counts{}) {
					got[name] = health
				}
			}
			g.Expect(got).To(Equal(want), "node health, want the recount")
		}).Should(Succeed())
	})
	It("should keep the contribution laws for node counts", func() {
		for _, base := range []clusternode.Counts{{}, {Nodes: 3, Unhealthy: 1}} {
			statetest.ExpectContribution(GinkgoT(), base, clusternode.NewCount(false), clusternode.NewCount(true))
			statetest.ExpectContribution(GinkgoT(), base, clusternode.NewCount(true), clusternode.NewCount(false))
		}
	})
})
