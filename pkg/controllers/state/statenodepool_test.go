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

package state_test

import (
	"sync"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("NodePoolState", func() {
	var nodeClaim *v1.NodeClaim
	var nodePool *v1.NodePool

	BeforeEach(func() {
		nodePool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "nodepool-2"}})
		nodeClaim = test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey: nodePool.Name,
				},
			},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
		ExpectApplied(ctx, env.Client, nodePool)
	})

	Context("ReserveNodeCount", func() {
		It("should reserve requested capacity when available", func() {
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 3)).To(HaveLen(3))

			// Should be able to reserve remaining capacity
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 2)).To(HaveLen(2))
		})

		It("should grant partial capacity when requested exceeds available", func() {
			// Reserve most capacity first
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 4)).To(HaveLen(4))

			// Request more than available, should get only what's left
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 5)).To(HaveLen(1))
		})

		It("should return zero when no capacity available", func() {
			// Reserve all capacity
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 5)).To(HaveLen(5))

			// No more capacity available
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 1)).To(BeEmpty())
		})

		It("should account for running NodeClaims", func() {
			// Add a running NodeClaim
			ExpectApplied(ctx, env.Client, nodeClaim)

			// Should have 4 slots available (5 limit - 1 running)
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 4)).To(HaveLen(4))

			// No more capacity
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 1)).To(BeEmpty())
		})

		It("should account for deleting NodeClaims", func() {
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectDeletionTimestampSet(ctx, env.Client, nodeClaim)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 1, 0)

			// Should have 4 slots available (5 limit - 1 deleting)
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 5)).To(HaveLen(4))
		})

		It("should be thread-safe with concurrent reservations", func() {
			var wg sync.WaitGroup
			var totalGranted int64
			numGoroutines := 10
			requestPerGoroutine := int64(1)
			limit := int64(5)

			for range numGoroutines {
				wg.Go(func() {
					reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, limit, requestPerGoroutine)
					Expect(err).ToNot(HaveOccurred())
					atomic.AddInt64(&totalGranted, int64(len(reservations)))
				})
			}

			wg.Wait()
			// Should not exceed the limit
			Expect(totalGranted).To(BeNumerically("<=", limit))
			Expect(totalGranted).To(Equal(limit)) // Should grant exactly the limit
		})
	})

	Context("ReserveReplicas", func() {
		It("should count active NodeClaims and in-flight creates against replicas, and deleting ones only against the limit", func() {
			ExpectApplied(ctx, env.Client, nodeClaim)
			deleting := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: nodeClaim.Labels}})
			ExpectApplied(ctx, env.Client, deleting)
			ExpectDeletionTimestampSet(ctx, env.Client, deleting)
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 10, 1)).To(HaveLen(1))

			Expect(cluster.NodePoolState.ReserveReplicas(ctx, nodePool.Name, 4, 10)).To(HaveLen(2))
			Expect(cluster.NodePoolState.ReserveReplicas(ctx, nodePool.Name, 10, 6)).To(HaveLen(1))
		})

		It("should count a NodeClaim rebooting in place as active", func() {
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDisruptionReason)
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeRebooting)
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
			Expect(cluster.NodePoolState.ReserveReplicas(ctx, nodePool.Name, 1, 10)).To(BeEmpty())
		})
	})

	Context("Reservations", func() {
		It("should release reserved capacity", func() {
			reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 3)
			Expect(err).ToNot(HaveOccurred())
			Expect(reservations).To(HaveLen(3))
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 3)).To(HaveLen(2))

			reservations.Release()
			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 4)).To(HaveLen(3))
		})

		It("should not release a reservation twice", func() {
			reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 2)
			Expect(err).ToNot(HaveOccurred())
			Expect(reservations).To(HaveLen(2))
			reservations[0].Release()
			reservations[0].Release()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 1)
		})

		It("should count a created NodeClaim in place of its released reservation", func() {
			reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 5, 1)
			Expect(err).ToNot(HaveOccurred())
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 1)
			ExpectApplied(ctx, env.Client, nodeClaim)
			reservations.Release()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
		})

		It("should be thread-safe with concurrent releases", func() {
			reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 10, 10)
			Expect(err).ToNot(HaveOccurred())
			Expect(reservations).To(HaveLen(10))

			var wg sync.WaitGroup
			for range 50 {
				wg.Go(func() { reservations.Release() })
			}
			wg.Wait()

			Expect(cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, 10, 100)).To(HaveLen(10))
		})
	})

	// The cache is held for each spec, so that NodePoolState sees only its own writes until it's resumed.
	Context("Ledger", func() {
		reserve := func(limit int64) state.Reservations {
			GinkgoHelper()
			reservations, err := cluster.NodePoolState.ReserveNodeCount(ctx, nodePool.Name, limit, 1)
			Expect(err).ToNot(HaveOccurred())
			return reservations
		}
		BeforeEach(func() { holdNodeClaimCache() })

		It("should count a created NodeClaim until the cache lists it", func() {
			reservations := reserve(1)
			Expect(reservations).To(HaveLen(1))
			ExpectApplied(ctx, env.Client, nodeClaim)
			reservations[0].Bind(nodeClaim.Name)
			reservations.Release()

			Expect(reserve(1)).To(BeEmpty(), "admitted past limits.nodes before the cache listed a created NodeClaim")
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 1)
			nodeClaimCache.Resume()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
		})

		It("should end a bound reservation at its TTL when the cache never lists its NodeClaim", func() {
			reservations := reserve(1)
			reservations[0].Bind("created-and-deleted")
			nodeClaimCache.Resume()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 1)
			env.Clock.Step(state.ReservationTTL)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 0)
		})

		It("should hold a reservation for a create that may have committed until its TTL", func() {
			reservations := reserve(1)
			reservations[0].Bind("")
			reservations.Release()
			nodeClaimCache.Resume()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 1)
			env.Clock.Step(state.ReservationTTL)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 0)
		})

		It("should count a NodeClaim marked leaving until the cache shows it deleting", func() {
			nodeClaimCache.Resume()
			nodeClaim.Finalizers = []string{v1.TerminationFinalizer}
			ExpectApplied(ctx, env.Client, nodeClaim)
			holdNodeClaimCache()
			ExpectDeletionTimestampSet(ctx, env.Client, nodeClaim)
			cluster.NodePoolState.MarkLeaving(nodePool.Name, nodeClaim.Name)

			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 1, 0)
			nodeClaimCache.Resume()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 1, 0)
		})

		It("should follow the cache once it shows a NodeClaim marked leaving as disrupted", func() {
			nodeClaimCache.Resume()
			ExpectApplied(ctx, env.Client, nodeClaim)
			holdNodeClaimCache()
			nodeClaim.StatusConditions().SetTrue(v1.ConditionTypeDisruptionReason)
			ExpectApplied(ctx, env.Client, nodeClaim)
			cluster.NodePoolState.MarkLeaving(nodePool.Name, nodeClaim.Name)
			nodeClaimCache.Resume()
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 1, 0)

			// Another writer clears the condition.
			Expect(nodeClaim.StatusConditions().Clear(v1.ConditionTypeDisruptionReason)).To(Succeed())
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
		})

		It("should stop counting a NodeClaim as leaving once unmarked, or once gone", func() {
			nodeClaimCache.Resume()
			ExpectApplied(ctx, env.Client, nodeClaim)
			cluster.NodePoolState.MarkLeaving(nodePool.Name, nodeClaim.Name)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 1, 0)
			cluster.NodePoolState.UnmarkLeaving(nodePool.Name, nodeClaim.Name)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)

			cluster.NodePoolState.MarkLeaving(nodePool.Name, nodeClaim.Name)
			ExpectDeleted(ctx, env.Client, nodeClaim)
			ExpectStateNodePoolCount(cluster, nodePool.Name, 0, 0, 0)
			ExpectApplied(ctx, env.Client, test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeClaim.Name, Labels: nodeClaim.Labels}}))
			ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
		})
	})

	It("should not count NodeClaims of other NodePools", func() {
		ExpectApplied(ctx, env.Client, nodeClaim)
		other := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: "other"}}})
		ExpectApplied(ctx, env.Client, other)
		ExpectReconcileSucceeded(ctx, nodeClaimController, client.ObjectKeyFromObject(other))
		ExpectStateNodePoolCount(cluster, nodePool.Name, 1, 0, 0)
	})
})
