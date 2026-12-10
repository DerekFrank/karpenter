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
	"sync"
	"sync/atomic"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"

	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("NodePoolState", func() {
	var nodeClaim *v1.NodeClaim
	var np *v1.NodePool

	BeforeEach(func() {
		np = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "nodepool-2"}})
		nodeClaim = test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey: np.Name,
				},
			},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
		ExpectApplied(ctx, env.Client, np)
	})

	Context("ReserveReplicas", func() {
		It("should reserve up to replicas less what is active and reserved", func() {
			Expect(cs.Replicas.ReserveReplicas(np.Name, 3, 5)).To(HaveLen(3))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 5, 5)).To(HaveLen(2))
		})

		It("should grant partial capacity when replicas exceed the limit", func() {
			Expect(cs.Replicas.ReserveReplicas(np.Name, 4, 5)).To(HaveLen(4))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(HaveLen(1))
		})

		It("should return no reservations when no capacity is available", func() {
			Expect(cs.Replicas.ReserveReplicas(np.Name, 5, 5)).To(HaveLen(5))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(BeEmpty())
			Expect(cs.Replicas.ReserveReplicas(np.Name, -1, 5)).To(BeEmpty())
		})

		It("should reserve nothing against a NodePool the store doesn't hold", func() {
			Expect(cs.Replicas.ReserveReplicas("deleted", 3, 5)).To(BeEmpty())
			Expect(cs.Replicas.ReserveReplacements("deleted", 3, 5, 1)).To(BeEmpty())
			Expect(karpentercluster.UsageReservations(cs).ReserveResources("never-created", "deleted", nil, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, nil)).To(BeNil())
		})

		It("should account for running NodeClaims", func() {
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 1, 0, 0)

			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(HaveLen(4))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(BeEmpty())
		})

		It("should account for deleting NodeClaims", func() {
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 1, 0, 0)
			ExpectMarkedForDeletion(karpentercluster.Deletion(cs), nodeClaim.Name)

			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(HaveLen(4))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 10, 5)).To(BeEmpty())
		})

		It("should never grant more than the limit to concurrent callers", func() {
			var wg sync.WaitGroup
			var granted atomic.Int64
			for range 10 {
				wg.Go(func() {
					granted.Add(int64(len(cs.Replicas.ReserveReplicas(np.Name, 10, 5))))
				})
			}
			wg.Wait()
			Expect(granted.Load()).To(BeEquivalentTo(5))
		})
	})

	Context("Reservations", func() {
		It("should free a released reservation", func() {
			reservations := cs.Replicas.ReserveReplicas(np.Name, 5, 5)
			Expect(reservations).To(HaveLen(5))
			reservations[:2].Release()
			ExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 3)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 5, 5)).To(HaveLen(2))
		})

		It("should release a reservation once", func() {
			reservations := cs.Replicas.ReserveReplicas(np.Name, 2, 5)
			reservations[0].Release()
			reservations[0].Release()
			ExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 1)
		})

		It("should hold until the NodeClaim of its name counts in its place, and never count the NodeClaim zero times", func() {
			reservations := cs.Replicas.ReserveReplicas(np.Name, 1, 1)
			Expect(reservations).To(HaveLen(1))

			// Cluster state hasn't seen the NodeClaim yet: the reservation holds its node.
			ConsistentlyExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 1)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 1, 1)).To(BeEmpty())

			nodeClaim.Name = reservations[0].NodeClaimName
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 1, 0, 0)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 1, 1)).To(BeEmpty())
		})

		It("should hold for another NodeClaim than one the counts already include", func() {
			reservations := cs.Replicas.ReserveReplicas(np.Name, 1, 2)
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 1, 0, 1)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 2, 2)).To(BeEmpty())

			reservations.Release()
			ExpectNodePoolCounts(cs.NodePools, np.Name, 1, 0, 0)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 2, 2)).To(HaveLen(1))
		})

		It("should stop counting a NodeClaim deleted once it counted in its reservation's place", func() {
			reservations := cs.Replicas.ReserveReplicas(np.Name, 1, 2)
			ConsistentlyExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 1)

			nodeClaim.Name = reservations[0].NodeClaimName
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectDeleted(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 0)
		})

		It("should expire a reservation whose NodeClaim is never created", func() {
			Expect(cs.Replicas.ReserveReplicas(np.Name, 1, 2)).To(HaveLen(1))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 2, 2)).To(HaveLen(1))
			Expect(cs.Replicas.ReserveReplicas(np.Name, 3, 2)).To(BeEmpty())

			env.Clock.Step(nodepool.ReservationTTL)
			ExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 0)
			Expect(cs.Replicas.ReserveReplicas(np.Name, 2, 2)).To(HaveLen(2))
		})

		It("should keep reservations while a NodePool has no NodeClaims", func() {
			Expect(cs.Replicas.ReserveReplicas(np.Name, 2, 5)).To(HaveLen(2))
			ExpectNodePoolCounts(cs.NodePools, np.Name, 0, 0, 2)
		})
	})
})

var _ = Describe("NodePoolState Tracking", func() {
	var nodeClaim *v1.NodeClaim
	var nodeClaim2 *v1.NodeClaim
	var nodePool2 *v1.NodePool

	BeforeEach(func() {
		nodePool2 = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "nodepool2"}})
		ExpectApplied(ctx, env.Client, nodePool2)

		nodeClaim = test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: "test-nodeclaim",
				Labels: map[string]string{
					v1.NodePoolLabelKey: nodePool.Name,
				},
			},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})

		nodeClaim2 = test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: "test-nodeclaim-2",
				Labels: map[string]string{
					v1.NodePoolLabelKey: nodePool2.Name,
				},
			},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
	})

	Context("UpdateNodeClaim", func() {
		Context("New NodeClaim gets added", func() {
			It("should track NodeClaim in running state when created with ProviderID", func() {
				ExpectApplied(ctx, env.Client, nodeClaim)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				_, held := cs.NodeClaims.Get(nodeClaim.Name)
				Expect(held).To(BeTrue())
			})

			It("should track NodeClaim without ProviderID", func() {
				nodeClaimWithoutProvider := test.NodeClaim(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name: "test-nodeclaim-no-provider",
						Labels: map[string]string{
							v1.NodePoolLabelKey: nodePool.Name,
						},
					},
					// No ProviderID set
				})

				ExpectApplied(ctx, env.Client, nodeClaimWithoutProvider)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				_, held := cs.NodeClaims.Get(nodeClaimWithoutProvider.Name)
				Expect(held).To(BeTrue())
			})

			It("should not track NodeClaim that has no nodepool", func() {
				nodeClaimWithoutNodePool := test.NodeClaim(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name: "test-nodeclaim-no-provider",
					},
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					}})

				ExpectApplied(ctx, env.Client, nodeClaimWithoutNodePool)

				ConsistentlyExpectNodePoolCounts(cs.NodePools, "", 0, 0, 0)

				_, held := cs.NodeClaims.Get(nodeClaimWithoutNodePool.Name)
				Expect(held).To(BeTrue())
			})

			It("should track multiple NodeClaims in the same NodePool", func() {
				nodeClaim3 := test.NodeClaim(v1.NodeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name: "test-nodeclaim-2",
						Labels: map[string]string{
							v1.NodePoolLabelKey: nodePool.Name,
						},
					},
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					},
				})

				ExpectApplied(ctx, env.Client, nodeClaim, nodeClaim3)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 2, 0, 0)
			})

			It("should track NodeClaims across different NodePools", func() {
				ExpectApplied(ctx, env.Client, nodeClaim, nodeClaim2)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
				ExpectNodePoolCounts(cs.NodePools, nodePool2.Name, 1, 0, 0)
			})
		})

		Context("Updates to existing NodeClaim", func() {
			BeforeEach(func() {
				ExpectApplied(ctx, env.Client, nodeClaim)
			})

			It("should be a no-op when NodeClaim is already tracked and no state change", func() {
				// Verify initial state
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				// Update NodeClaim with annotation change (no state change)
				nodeClaim.Annotations = map[string]string{"test": "annotation"}
				ExpectApplied(ctx, env.Client, nodeClaim)

				// State should remain the same
				ConsistentlyExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			})

			It("should handle NodeClaim ProviderID change", func() {
				// Verify initial state
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				// Change ProviderID
				nodeClaim.Status.ProviderID = test.RandomProviderID()
				ExpectApplied(ctx, env.Client, nodeClaim)

				// Should still track the NodeClaim correctly
				ConsistentlyExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			})

			It("should count a NodeClaim as deleting once it's disrupted, and as active once the disruption clears", func() {
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				nodeClaim.StatusConditions().SetTrueWithReason(v1.ConditionTypeDisruptionReason, string(v1.DisruptionReasonDrifted), string(v1.DisruptionReasonDrifted))
				ExpectApplied(ctx, env.Client, nodeClaim)
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 1, 0)

				nodeClaim.Annotations = map[string]string{"updated": "true"}
				ExpectApplied(ctx, env.Client, nodeClaim)
				ConsistentlyExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 1, 0)

				Expect(nodeClaim.StatusConditions().Clear(v1.ConditionTypeDisruptionReason)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodeClaim)
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			})

			It("should count a NodeClaim as deleting once it's being deleted", func() {
				nodeClaim.Finalizers = []string{v1.TerminationFinalizer}
				ExpectApplied(ctx, env.Client, nodeClaim)
				Expect(env.Client.Delete(ctx, nodeClaim)).To(Succeed())
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 1, 0)
			})

			It("should not change the counts when a node is marked for deletion", func() {
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
				ExpectMarkedForDeletion(karpentercluster.Deletion(cs), nodeClaim.Name)
				ConsistentlyExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			})

			It("should handle NodeClaim cleanup correctly", func() {
				ExpectApplied(ctx, env.Client, nodeClaim)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)

				// Delete the NodeClaim
				ExpectDeleted(ctx, env.Client, nodeClaim)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 0, 0)
			})
		})

		Context("DeleteNodeClaim", func() {
			BeforeEach(func() {
				ExpectApplied(ctx, env.Client, nodeClaim)
			})

			It("should remove NodeClaim from nodepool state", func() {
				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
				_, held := cs.NodeClaims.Get(nodeClaim.Name)
				Expect(held).To(BeTrue())

				ExpectDeleted(ctx, env.Client, nodeClaim)

				ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 0, 0)
				Eventually(func() bool { _, held := cs.NodeClaims.Get(nodeClaim.Name); return held }).Should(BeFalse())
			})

		})

	})

	Context("ReserveReplicas", func() {
		BeforeEach(func() {
			ExpectApplied(ctx, env.Client, nodeClaim)
		})

		It("should reserve up to the limit counting active, deleting and reserved nodes", func() {
			disrupted := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
			disrupted.StatusConditions().SetTrue(v1.ConditionTypeDisruptionReason)
			ExpectApplied(ctx, env.Client, disrupted)
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 1, 0)

			first := cs.Replicas.ReserveReplicas(nodePool.Name, 3, 5)
			Expect(first).To(HaveLen(2))
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 1, 2)
			second := cs.Replicas.ReserveReplicas(nodePool.Name, 10, 5)
			Expect(second).To(HaveLen(1))
			Expect(cs.Replicas.ReserveReplicas(nodePool.Name, 10, 5)).To(BeEmpty())

			first.Release()
			second.Release()
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 1, 0)
		})

		It("should keep reservations when a NodePool's last NodeClaim is deleted", func() {
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			Expect(cs.Replicas.ReserveReplicas(nodePool.Name, 3, 5)).To(HaveLen(2))
			ExpectDeleted(ctx, env.Client, nodeClaim)
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 0, 0, 2)
		})

		It("should reserve atomically under concurrent callers", func() {
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 0)
			var wg sync.WaitGroup
			var granted atomic.Int64
			for range 50 {
				wg.Go(func() { granted.Add(int64(len(cs.Replicas.ReserveReplicas(nodePool.Name, 10, 10)))) })
			}
			wg.Wait()
			Expect(granted.Load()).To(BeEquivalentTo(9))
			ExpectNodePoolCounts(cs.NodePools, nodePool.Name, 1, 0, 9)
		})
	})
})
