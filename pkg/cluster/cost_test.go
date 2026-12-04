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
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/object"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/controllers/nodepool/pricing"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("ClusterCost", func() {
	var testNodePool *v1.NodePool
	var testNodePool2 *v1.NodePool
	var testInstanceType *cloudprovider.InstanceType
	var spotOffering *cloudprovider.Offering
	var onDemandOffering *cloudprovider.Offering
	BeforeEach(func() {
		testNodePool = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "test-nodepool"},
		})
		testNodePool2 = test.NodePool(v1.NodePool{
			ObjectMeta: metav1.ObjectMeta{Name: "test-nodepool-2"},
		})

		spotOffering = &cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeSpot,
				corev1.LabelTopologyZone: "test-zone-1",
			}),
			Price:      1.50,
			Available:  true,
			Compatible: true,
		}

		onDemandOffering = &cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{
				v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
				corev1.LabelTopologyZone: "test-zone-1",
			}),
			Price:      3.00,
			Available:  true,
			Compatible: true,
		}

		testInstanceType = &cloudprovider.InstanceType{
			Name: "test-instance",
			Offerings: []*cloudprovider.Offering{
				spotOffering,
				onDemandOffering,
			},
		}
		cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{testInstanceType}

		ExpectApplied(ctx, env.Client, testNodePool, testNodePool2)
	})
	Context("Pricing new offerings", func() {
		It("should update costs correctly for single spot offering to empty nodepool", func() {
			initialClusterCost := clusterCost.GetClusterCost()
			Expect(initialClusterCost).To(BeNumerically("~", 0.0, 0.001),
				"Cluster cost should start at 0")
			RunTrackNodeClaimTest(
				clusterCost,
				testNodePool,
				testInstanceType.Name,
				spotOffering.CapacityType(),
				spotOffering.Zone(),
				1.50, // expectedNodePoolCost
				1.50, // expectedClusterCost
			)
		})
		It("should update costs correctly for single on-demand offering to empty nodepool", func() {
			// Setup: Empty cluster cost (no existing offerings)
			// No setup needed - starting with clean state
			RunTrackNodeClaimTest(
				clusterCost,
				testNodePool,
				testInstanceType.Name,
				onDemandOffering.CapacityType(),
				onDemandOffering.Zone(),
				3.00, // expectedNodePoolCost
				3.00, // expectedClusterCost
			)
		})

		It("should update costs correctly for duplicate spot offering to increment count", func() {
			// Setup: Add initial spot offering to create baseline
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)

			RunTrackNodeClaimTest(
				clusterCost,
				testNodePool,
				testInstanceType.Name,
				spotOffering.CapacityType(),
				spotOffering.Zone(),
				3.00, // expectedNodePoolCost (2 * 1.50)
				3.00, // expectedClusterCost
			)
		})

		It("should update costs correctly for different offering types to same nodepool", func() {
			// Setup: Add spot offering first, then test will add on-demand offering
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)

			RunTrackNodeClaimTest(
				clusterCost,
				testNodePool,
				testInstanceType.Name,
				onDemandOffering.CapacityType(),
				onDemandOffering.Zone(),
				4.50, // expectedNodePoolCost (1.50 + 3.00)
				4.50, // expectedClusterCost
			)
		})

		It("should update costs correctly for offering to different nodepool", func() {
			// Setup: Add spot offering to first nodepool, then test will add on-demand to second nodepool
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)

			RunTrackNodeClaimTest(
				clusterCost,
				testNodePool2,
				testInstanceType.Name,
				onDemandOffering.CapacityType(),
				onDemandOffering.Zone(),
				3.00, // expectedNodePoolCost (second nodepool cost)
				4.50, // expectedClusterCost (1.50 + 3.00 total)
			)
		})
	})

	Context("Deleted NodeClaims", func() {
		It("should update costs correctly for single spot offering from nodepool with one offering", func() {
			// Setup: Add one spot offering to remove
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)

			RunDeleteNodeClaimTest(
				clusterCost,
				nodeClaim,
				testNodePool,
				0.0, // expectedNodePoolCost
				0.0, // expectedClusterCost
			)
		})

		It("should update costs correctly for one instance of duplicate spot offering", func() {
			// Setup: Add same spot offering twice so removing one leaves one remaining
			nodeClaim1 := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			nodeClaim2 := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			nodeClaim2.Name = "test-nodeclaim-2"
			trackNodeClaim(nodeClaim1)
			trackNodeClaim(nodeClaim2)

			RunDeleteNodeClaimTest(
				clusterCost,
				nodeClaim1,
				testNodePool,
				1.50, // expectedNodePoolCost (one offering remains)
				1.50, // expectedClusterCost
			)
		})

		It("should update costs correctly for spot offering from nodepool with mixed offerings", func() {
			// Setup: Add both spot and on-demand offerings, test will remove spot
			spotNodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			onDemandNodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			onDemandNodeClaim.Name = "test-nodeclaim-ondemand"
			trackNodeClaim(spotNodeClaim)
			trackNodeClaim(onDemandNodeClaim)

			RunDeleteNodeClaimTest(
				clusterCost,
				spotNodeClaim,
				testNodePool,
				3.00, // expectedNodePoolCost (only on-demand remains)
				3.00, // expectedClusterCost
			)
		})

		It("should update costs correctly for offering from one of multiple nodepools", func() {
			// Setup: Add spot offering to first nodepool and on-demand to second nodepool
			spotNodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			onDemandNodeClaim := createTestNodeClaim(testNodePool2, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			onDemandNodeClaim.Name = "test-nodeclaim-ondemand"
			trackNodeClaim(spotNodeClaim)
			trackNodeClaim(onDemandNodeClaim)

			RunDeleteNodeClaimTest(
				clusterCost,
				spotNodeClaim,
				testNodePool,
				0.0, // expectedNodePoolCost (first nodepool now empty)
				3.0, // expectedClusterCost (only second nodepool remains)
			)
		})

		It("should update costs correctly for last offering completely removes nodepool entry", func() {
			// Setup: Add single spot offering to remove completely
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)

			RunDeleteNodeClaimTest(
				clusterCost,
				nodeClaim,
				testNodePool,
				0.0, // expectedNodePoolCost
				0.0, // expectedClusterCost
			)
		})
	})

	Context("UpdateOfferings", func() {
		It("should recalculate cluster cost appropriately when nodeoverlays change", func() {
			GinkgoHelper()
			// Cluster state with the NodeOverlay feature gate, whose NodePools' instance types carry their overlays.
			ctx := options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
			gated := karpentercluster.New(ctx, env.Clock, env.Overlay, cloudProvider, karpentercluster.WithSources(env.Sources))
			DeferCleanup(gated.Close)
			UseInstanceTypeFeed(gated, cloudProvider)
			gatedCost := gated.Cost
			pricingController := pricing.NewController(env.Clock, gated.NodePoolState, gatedCost)
			nodeOverlayController := nodeoverlay.NewController(env.Clock, env.Overlay, gated.NodeOverlays, gated.NodePoolState, gated.NodeClasses, gated.InstanceTypes, gated.Adjustments)
			ExpectInstanceTypesPublished(ctx, env.Client)
			ExpectReconcileSucceeded(ctx, nodeOverlayController, client.ObjectKey{})

			// Setup: Add initial offering to establish baseline cost
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			ExpectApplied(ctx, env.Client, nodeClaim)
			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool))

			// Verify initial cost
			initialCost := gatedCost.GetNodepoolCost(testNodePool)
			Expect(initialCost).To(BeNumerically("~", 1.50, 0.001))
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      v1.NodePoolLabelKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{testNodePool.Name},
						},
					},
					PriceAdjustment: new("+2.5"),
					Weight:          new(int32(10000)),
				},
			})

			ExpectApplied(ctx, env.Client, overlay)
			ExpectReconcileSucceeded(ctx, nodeOverlayController, client.ObjectKey{})
			// The overlay's price reaches the offering's entry through a Derive of its adjustment.
			var its cloudprovider.InstanceTypes
			Eventually(func(g Gomega) {
				var ok bool
				its, ok = gated.InstanceTypes.NodePool(testNodePool)
				g.Expect(ok).To(BeTrue())
				g.Expect(its).To(HaveLen(1))
				g.Expect(its[0].Offerings[0].Price).To(BeNumerically("~", 4.0, 0.001))
			}).Should(Succeed())
			// The pricing controller reprices on its refresh period; price the NodePool with what it reads now.
			gatedCost.UpdateOfferings(ctx, testNodePool, its)

			// Verify cost has been updated to reflect new price
			updatedCost := gatedCost.GetNodepoolCost(testNodePool)
			Expect(updatedCost).To(BeNumerically("~", 4.0, 0.001),
				"NodePool cost should be updated to reflect new offering price from nodeoverlay")

			// Verify cluster cost is also updated
			total := gatedCost.GetClusterCost()
			Expect(total).To(BeNumerically("~", 4.0, 0.001),
				"Cluster cost should be updated to reflect new offering price")
		})

		It("should recalculate cluster cost appropriately when cloud provider updates the price of offerings", func() {
			GinkgoHelper()
			// Setup: Add multiple nodeclaims across different nodepools to test comprehensive recalculation
			spotNodeClaim1 := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			onDemandNodeClaim1 := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			onDemandNodeClaim1.Name = "test-nodeclaim-ondemand1"
			spotNodeClaim2 := createTestNodeClaim(testNodePool2, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			spotNodeClaim2.Name = "test-nodeclaim-spot2"

			trackNodeClaim(spotNodeClaim1)
			trackNodeClaim(onDemandNodeClaim1)
			trackNodeClaim(spotNodeClaim2)

			// Verify initial costs
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 4.50, 0.001))  // 1.50 + 3.00
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool2) }).Should(BeNumerically("~", 1.50, 0.001)) // 1.50
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 6.00, 0.001))                                           // 4.50 + 1.50

			// Simulate cloud provider price changes
			updatedSpotOffering := &cloudprovider.Offering{
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:  v1.CapacityTypeSpot,
					corev1.LabelTopologyZone: "test-zone-1",
				}),
				Price:      2.50, // Changed from 1.50 to 2.50
				Available:  true,
				Compatible: true,
			}

			updatedInstanceType := &cloudprovider.InstanceType{
				Name: "test-instance",
				Offerings: []*cloudprovider.Offering{
					updatedSpotOffering,
					onDemandOffering,
				},
			}

			// Update cloudProvider with new prices
			cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{updatedInstanceType}

			// Call UpdateOfferings to trigger cost recalculation
			clusterCost.UpdateOfferings(ctx, testNodePool, cloudProvider.InstanceTypeList)
			clusterCost.UpdateOfferings(ctx, testNodePool2, cloudProvider.InstanceTypeList)

			// Verify costs have been updated across all nodepools
			finalNodePool1Cost := clusterCost.GetNodepoolCost(testNodePool)
			finalNodePool2Cost := clusterCost.GetNodepoolCost(testNodePool2)
			finalClusterCost := clusterCost.GetClusterCost()

			Expect(finalNodePool1Cost).To(BeNumerically("~", 5.50, 0.001), // 2.50 + 3.00
				"NodePool1 cost should reflect updated prices for both offerings")
			Expect(finalNodePool2Cost).To(BeNumerically("~", 2.50, 0.001), // 2.50
				"NodePool2 cost should reflect updated spot offering price")
			Expect(finalClusterCost).To(BeNumerically("~", 8.00, 0.001), // 5.50 + 2.50
				"Cluster cost should be sum of all updated nodepool costs")
		})
		It("should track count correctly when re-adding an offering after the key was deleted", func() {
			// An offering whose count reached zero leaves the NodePool's offerings, and a NodeClaim of it
			// counts from zero again, rather than re-adding its key with a count of zero, which would undercount
			// an offering that fully scaled down and back up.
			//
			// To trigger: keep an anchor alive, so the NodePool keeps counting, and cycle a different
			// offering through add→remove→re-add.

			// Use two different instance types so the offering key deleted
			// for one doesn't get recreated when the other's nodepool update runs
			spotInstance := &cloudprovider.InstanceType{
				Name:      "spot-only",
				Offerings: []*cloudprovider.Offering{spotOffering},
			}
			odInstance := &cloudprovider.InstanceType{
				Name:      "od-only",
				Offerings: []*cloudprovider.Offering{onDemandOffering},
			}
			cloudProvider.InstanceTypeList = []*cloudprovider.InstanceType{spotInstance, odInstance}

			// Add anchor with on-demand instance
			anchor := createTestNodeClaim(testNodePool, odInstance.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			anchor.Name = "anchor"
			trackNodeClaim(anchor)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 3.00, 0.001))

			// Add and remove a spot nodeclaim
			nc1 := createTestNodeClaim(testNodePool, spotInstance.Name, spotOffering.CapacityType(), spotOffering.Zone())
			nc1.Name = "spot-first"
			trackNodeClaim(nc1)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 4.50, 0.001))
			ExpectDeleted(ctx, env.Client, nc1)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 3.00, 0.001))

			// Re-add spot — the spot offering key left the NodePool's offerings, but the NodePool keeps
			// counting the anchor.
			nc2 := createTestNodeClaim(testNodePool, spotInstance.Name, spotOffering.CapacityType(), spotOffering.Zone())
			nc2.Name = "spot-second"
			trackNodeClaim(nc2)

			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 4.50, 0.001), "cost should be 4.50 (3.00 anchor + 1.50 spot)")

			// Reprice the NodePool, which costs every offering it counts. A spot offering counted zero
			// times would cost 0*1.50 + 1*3.00 = 3.00 instead of 4.50.
			clusterCost.UpdateOfferings(ctx, testNodePool, cloudProvider.InstanceTypeList)
			costAfterRefresh := clusterCost.GetClusterCost()
			Expect(costAfterRefresh).To(BeNumerically("~", 4.50, 0.001),
				fmt.Sprintf("cost should still be 4.50 after a refresh reprices what the NodePool counts, got %v — indicates the re-added offering wasn't counted", costAfterRefresh))
		})
	})

	Context("Label changes", func() {
		It("should move a NodeClaim's cost when its offering changes", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 1.50, 0.001))

			// Each new version is a copy, as the API server's object is to a reader.
			nodeClaim = nodeClaim.DeepCopy()
			nodeClaim.Labels[v1.CapacityTypeLabelKey] = onDemandOffering.CapacityType()
			trackNodeClaim(nodeClaim)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 3.00, 0.001))
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 3.00, 0.001))
		})
		It("should move a NodeClaim's cost when its NodePool changes", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 1.50, 0.001))

			nodeClaim = nodeClaim.DeepCopy()
			nodeClaim.Labels[v1.NodePoolLabelKey] = testNodePool2.Name
			trackNodeClaim(nodeClaim)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("==", 0))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool2) }).Should(BeNumerically("~", 1.50, 0.001))
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 1.50, 0.001))
		})
		It("should stop counting a NodeClaim that loses a necessary label, and count it again once it's back", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 1.50, 0.001))

			nodeClaim = nodeClaim.DeepCopy()
			delete(nodeClaim.Labels, corev1.LabelTopologyZone)
			trackNodeClaim(nodeClaim)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("==", 0))

			nodeClaim = nodeClaim.DeepCopy()
			nodeClaim.Labels[corev1.LabelTopologyZone] = spotOffering.Zone()
			trackNodeClaim(nodeClaim)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 1.50, 0.001))
		})
		It("should count a NodeClaim once however often it's observed", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			for range 3 {
				trackNodeClaim(nodeClaim)
			}
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 1.50, 0.001))
		})
	})

	Context("DropPrices", func() {
		It("should drop a deleted NodePool's prices and count nothing once its NodeClaims are gone", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			other := createTestNodeClaim(testNodePool2, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			trackNodeClaim(nodeClaim)
			trackNodeClaim(other)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 4.50, 0.001))

			clusterCost.DropPrices(testNodePool.Name)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("==", 0))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool2) }).Should(BeNumerically("~", 3.00, 0.001))

			ExpectDeleted(ctx, env.Client, nodeClaim)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 3.00, 0.001))
		})
		It("should drop the prices of a NodePool the pricing controller doesn't find", func() {
			nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 1.50, 0.001))
			ExpectDeleted(ctx, env.Client, testNodePool)

			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("==", 0))
		})
	})

	Context("Pricing refresh", func() {
		It("should reprice every NodePool's NodeClaims from the cloud provider", func() {
			spot := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
			onDemand := createTestNodeClaim(testNodePool2, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			trackNodeClaim(spot)
			trackNodeClaim(onDemand)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 4.50, 0.001))

			spotOffering.Price = 2.00
			onDemandOffering.Price = 5.00
			// Observing a NodeClaim of an offering already priced doesn't read prices again.
			trackNodeClaim(spot)
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 4.50, 0.001))

			// The prices hold for the refresh period.
			env.Clock.Step(time.Hour)
			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool))
			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool2))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 2.00, 0.001))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool2) }).Should(BeNumerically("~", 5.00, 0.001))
			Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", 7.00, 0.001))
		})
		It("should count an offering the cloud provider doesn't have at nothing until a refresh finds it", func() {
			nodeClaim := createTestNodeClaim(testNodePool, "unknown-instance", spotOffering.CapacityType(), spotOffering.Zone())
			trackNodeClaim(nodeClaim)
			// The NodePool counts the NodeClaim, and its prices price the offering, as not found.
			Eventually(func() int { return clusterCost.CountedOfferings(testNodePool.Name) }).Should(Equal(1))
			Expect(clusterCost.Priced(testNodePool.Name)).To(BeTrue())
			Expect(clusterCost.GetNodepoolCost(testNodePool)).To(BeNumerically("==", 0))

			cloudProvider.InstanceTypeList = append(cloudProvider.InstanceTypeList, &cloudprovider.InstanceType{
				Name:      "unknown-instance",
				Offerings: []*cloudprovider.Offering{spotOffering},
			})
			ExpectInstanceTypesPublished(ctx, env.Client)
			// An offering priced as not found holds until the refresh period passes.
			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool))
			Consistently(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("==", 0))
			env.Clock.Step(time.Hour)
			ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKeyFromObject(testNodePool))
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 1.50, 0.001))
		})
	})

	Context("NodeClaimPriceProvider", func() {
		const priceAnnotation = "karpenter.test.sh/launch-price"
		BeforeEach(func() {
			cloudprovider.SetNodeClaimPriceProvider(annotationPricer{key: priceAnnotation})
			DeferCleanup(test.ResetNodeClaimPriceProvider)
		})
		It("should price NodeClaims with the pricer", func() {
			annotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			annotated.Annotations = map[string]string{priceAnnotation: "0.75"}
			unannotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			unannotated.Name = "test-nodeclaim-unannotated"

			trackNodeClaim(annotated)
			trackNodeClaim(unannotated)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 3.75, 0.001)) // 0.75 + 3.00
		})
		It("should reprice NodeClaims with the pricer when offerings change", func() {
			annotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			annotated.Annotations = map[string]string{priceAnnotation: "0.75"}
			unannotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			unannotated.Name = "test-nodeclaim-unannotated"
			trackNodeClaim(annotated)
			trackNodeClaim(unannotated)

			onDemandOffering.Price = 4.00
			clusterCost.UpdateOfferings(ctx, testNodePool, cloudProvider.InstanceTypeList)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 4.75, 0.001)) // 0.75 + 4.00
		})
		It("should remove a NodeClaim's pricer price when it's deleted", func() {
			annotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			annotated.Annotations = map[string]string{priceAnnotation: "0.75"}
			unannotated := createTestNodeClaim(testNodePool, testInstanceType.Name, onDemandOffering.CapacityType(), onDemandOffering.Zone())
			unannotated.Name = "test-nodeclaim-unannotated"
			trackNodeClaim(annotated)
			trackNodeClaim(unannotated)

			ExpectDeleted(ctx, env.Client, annotated)
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", 3.00, 0.001))
		})
	})
	Context("Concurrency", func() {
		It("should be thread-safe with concurrent NodeClaim deletions", func() {
			GinkgoHelper()
			numGoroutines := 10
			numOperationsPerGoroutine := 5
			totalOperations := numGoroutines * numOperationsPerGoroutine
			var nodeClaims []*v1.NodeClaim

			// Setup: Pre-populate with nodeclaims to remove
			for i := range totalOperations {
				nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
				nodeClaim.Name = fmt.Sprintf("test-nodeclaim-%d", i)
				nodeClaims = append(nodeClaims, nodeClaim)
			}
			trackNodeClaim(nodeClaims...)

			// Verify setup
			expectedInitialCost := float64(totalOperations) * spotOffering.Price
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("~", expectedInitialCost, 0.001))

			var wg sync.WaitGroup
			wg.Add(numGoroutines)

			// Launch multiple goroutines that concurrently remove nodeclaims
			for i := range numGoroutines {
				go func(goroutineIndex int) {
					defer GinkgoRecover()
					defer wg.Done()
					for j := range numOperationsPerGoroutine {
						nodeClaimIndex := goroutineIndex*numOperationsPerGoroutine + j
						ExpectDeleted(ctx, env.Client, nodeClaims[nodeClaimIndex])
					}
				}(i)
			}

			wg.Wait()

			// Verify final cost is zero after all removals
			Eventually(func() float64 { return clusterCost.GetNodepoolCost(testNodePool) }).Should(BeNumerically("==", 0.0),
				"Final cost should be zero after removing all nodeclaims")
		})

		It("should handle concurrent updates while reading costs", func() {
			GinkgoHelper()
			numReaders := 2
			numWriters := 1
			operationsPerWriter := 10
			duration := time.Second * 2

			var wg sync.WaitGroup
			stopChan := make(chan struct{})
			var nodeClaims []*v1.NodeClaim

			// Pre-create nodeclaims for concurrent operations
			for i := range operationsPerWriter {
				nodeClaim := createTestNodeClaim(testNodePool, testInstanceType.Name, spotOffering.CapacityType(), spotOffering.Zone())
				nodeClaim.Name = fmt.Sprintf("test-nodeclaim-%d", i)
				nodeClaims = append(nodeClaims, nodeClaim)
			}

			// Launch reader goroutines that continuously read costs
			wg.Add(numReaders)
			for range numReaders {
				go func() {
					defer GinkgoRecover()
					defer wg.Done()
					for {
						select {
						case <-stopChan:
							return
						default:
							// Read costs continuously - these should never panic or return invalid values
							nodepoolCost := clusterCost.GetNodepoolCost(testNodePool)
							clusterCost := clusterCost.GetClusterCost()

							// Costs should always be non-negative
							Expect(nodepoolCost).To(BeNumerically(">=", 0.0))
							Expect(clusterCost).To(BeNumerically(">=", 0.0))
						}
					}
				}()
			}

			// Launch writer goroutines that add and remove nodeclaims
			wg.Add(numWriters)
			for i := range numWriters {
				go func(_ int) {
					defer GinkgoRecover()
					defer wg.Done()
					for j := range operationsPerWriter {
						// Randomly add or remove nodeclaims
						if j%2 == 0 {
							trackNodeClaim(nodeClaims[j])
						} else {
							// Only remove if we've added some nodeclaims
							if j > 0 {
								ExpectDeleted(ctx, env.Client, nodeClaims[j-1])
							}
						}

						// Small delay to allow readers to interleave
						time.Sleep(time.Millisecond * 10)
					}
				}(i)
			}

			// Stop readers after duration
			go func() {
				time.Sleep(duration)
				close(stopChan)
			}()

			wg.Wait()

			// Verify that operations completed successfully without race conditions
			// The exact final cost depends on the timing of operations, but it should be valid
			finalCost := clusterCost.GetNodepoolCost(testNodePool)
			Expect(finalCost).To(BeNumerically(">=", 0.0),
				"Final cost should be non-negative after concurrent operations")
		})
	})
})

func createTestNodeClaim(np *v1.NodePool, instanceName, capacityType, zone string) *v1.NodeClaim {
	return test.NodeClaim(v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: test.RandomName(),
			Labels: map[string]string{
				v1.NodePoolLabelKey:            np.Name,
				corev1.LabelInstanceTypeStable: instanceName,
				v1.CapacityTypeLabelKey:        capacityType,
				corev1.LabelTopologyZone:       zone,
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: object.GVK(np).GroupVersion().String(),
					Kind:       object.GVK(np).Kind,
					Name:       np.Name,
					UID:        np.UID,
				},
			},
		},
	})
}

// trackNodeClaim creates nodeClaim, or updates it, as the third party does, and reconciles the pricing controller for
// its NodePool, which the NodePool's new offering wakes. The cost tracker counts the NodeClaim as soon as the create
// returns, and prices its offering once the pricing controller has read the NodePool's instance types, which it
// first publishes, as the feed does once the provider's change wakes it.
func trackNodeClaim(nodeClaims ...*v1.NodeClaim) {
	GinkgoHelper()
	ExpectInstanceTypesPublished(ctx, env.Client)
	ExpectApplied(ctx, env.Client, lo.Map(nodeClaims, func(nc *v1.NodeClaim, _ int) client.Object { return nc })...)
	for _, nodeClaim := range nodeClaims {
		ExpectReconcileSucceeded(ctx, pricingController, client.ObjectKey{Name: nodeClaim.Labels[v1.NodePoolLabelKey]})
	}
}

func RunTrackNodeClaimTest(clusterCost *karpentercluster.ClusterCost, np *v1.NodePool, instanceName, capacityType, zone string, expectedNodePoolCost float64, expectedClusterCost float64) {
	GinkgoHelper()
	// Record initial costs before adding nodeclaim
	initialNodePoolCost := clusterCost.GetNodepoolCost(np)
	initialClusterCost := clusterCost.GetClusterCost()

	// Create and add the nodeclaim
	nodeClaim := createTestNodeClaim(np, instanceName, capacityType, zone)
	trackNodeClaim(nodeClaim)

	// Verify that nodepool cost has been updated correctly
	Eventually(func() float64 { return clusterCost.GetNodepoolCost(np) }).Should(BeNumerically("~", expectedNodePoolCost, 0.001),
		"NodePool cost should match expected value after adding nodeclaim")
	finalNodePoolCost := clusterCost.GetNodepoolCost(np)

	// Verify that cluster cost has been updated correctly
	Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", expectedClusterCost, 0.001),
		"Cluster cost should match expected value after adding nodeclaim")
	finalClusterCost := clusterCost.GetClusterCost()

	// Verify that costs have increased (or stayed same if starting from expected value)
	Expect(finalNodePoolCost).To(BeNumerically(">=", initialNodePoolCost),
		"NodePool cost should not decrease when adding nodeclaims")
	Expect(finalClusterCost).To(BeNumerically(">=", initialClusterCost),
		"Cluster cost should not decrease when adding nodeclaims")
}

func RunDeleteNodeClaimTest(clusterCost *karpentercluster.ClusterCost, nodeClaim *v1.NodeClaim, np *v1.NodePool, expectedNodePoolCost float64, expectedClusterCost float64) {
	GinkgoHelper()
	// Record initial costs before removing nodeclaim
	initialNodePoolCost := clusterCost.GetNodepoolCost(np)
	initialClusterCost := clusterCost.GetClusterCost()

	// Remove the nodeclaim
	ExpectDeleted(ctx, env.Client, nodeClaim)

	// Verify that nodepool cost has been updated correctly
	Eventually(func() float64 { return clusterCost.GetNodepoolCost(np) }).Should(BeNumerically("~", expectedNodePoolCost, 0.001),
		"NodePool cost should match expected value after removing nodeclaim")
	finalNodePoolCost := clusterCost.GetNodepoolCost(np)

	// Verify that cluster cost has been updated correctly
	Eventually(clusterCost.GetClusterCost).Should(BeNumerically("~", expectedClusterCost, 0.001),
		"Cluster cost should match expected value after removing nodeclaim")
	finalClusterCost := clusterCost.GetClusterCost()

	// Verify that costs have decreased (or stayed same if at zero)
	Expect(finalNodePoolCost).To(BeNumerically("<=", initialNodePoolCost),
		"NodePool cost should not increase when removing nodeclaims")
	Expect(finalClusterCost).To(BeNumerically("<=", initialClusterCost),
		"Cluster cost should not increase when removing nodeclaims")
}

// annotationPricer prices a NodeClaim by a price annotation, and otherwise by its offering.
type annotationPricer struct {
	cloudprovider.DefaultNodeClaimPriceProvider
	key string
}

func (p annotationPricer) NodeClaimPrice(ctx context.Context, nodeClaim *v1.NodeClaim, instanceType *cloudprovider.InstanceType) (float64, bool) {
	if price, err := strconv.ParseFloat(nodeClaim.Annotations[p.key], 64); err == nil {
		return price, true
	}
	return p.DefaultNodeClaimPriceProvider.NodeClaimPrice(ctx, nodeClaim, instanceType)
}
