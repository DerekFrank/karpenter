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

	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

var _ = Describe("NodeHealth", func() {
	// suiteNode is healthNode as the suite writes it through env.Client, which assigns its UID and resourceVersion.
	suiteNode := func(name, nodePool string, bad bool) *corev1.Node {
		node := healthNode(name, nodePool, bad)
		node.UID, node.ResourceVersion = "", ""
		return node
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
