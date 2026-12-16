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

package nodeoverlay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/Pallinder/go-randomdata"
	"github.com/imdario/mergo"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster"
	clusternodeoverlay "sigs.k8s.io/karpenter/pkg/cluster/nodeoverlay"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	ctx                   context.Context
	env                   *test.Environment
	cloudProvider         *fake.CloudProvider
	nodePool              *v1.NodePool
	nodePoolTwo           *v1.NodePool
	evaluation            *clusternodeoverlay.Controller
	nodeOverlayController *Controller
	cs                    cluster.State
)

// errUnevaluated is the error applied returns for a NodePool whose instance types aren't synced: its NodeClass's
// aren't published, or the controller hasn't evaluated the NodeOverlays against them.
var errUnevaluated = errors.New("nodepool's instance types aren't synced")

// applied returns the NodePool's instance types with its NodeOverlays applied, as cluster state reads them.
func applied(np *v1.NodePool) ([]*cloudprovider.InstanceType, error) {
	GinkgoHelper()
	its, readiness := instancetype.NodePool(cs.InstanceTypes, np)
	if readiness != instancetype.Current {
		return nil, errUnevaluated
	}
	return its, nil
}

// reconcileOverlays reconciles the evaluation, which wakes on the instance types the feed publishes, then the status
// controller for each NodeOverlay, which wakes on the validations the evaluation holds. It returns the evaluation's
// result.
func reconcileOverlays() reconcile.Result {
	GinkgoHelper()
	result := ExpectReconciled(ctx, evaluation, reconcile.Request{})
	reconcileStatuses()
	return result
}

// reconcileStatuses reconciles the status controller for each NodeOverlay.
func reconcileStatuses() {
	GinkgoHelper()
	for name := range cs.NodeOverlays.List() {
		ExpectReconciled(ctx, nodeOverlayController, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}
}

// withNodeClass gives the NodePool a NodeClass of its own named name, which it applies, so that the provider can report
// its instance types, or fail to, apart from the other NodePools'.
func withNodeClass(np *v1.NodePool, name string) *v1.NodePool {
	GinkgoHelper()
	ExpectApplied(ctx, env.Client, test.NodeClass(testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: name}}))
	np.Spec.Template.Spec.NodeClassRef = &v1.NodeClassReference{Group: np.Spec.Template.Spec.NodeClassRef.Group,
		Kind: np.Spec.Template.Spec.NodeClassRef.Kind, Name: name}
	return np
}

func reconcileOverlaysFailed() {
	GinkgoHelper()
	ExpectReconciledFailed(ctx, evaluation, reconcile.Request{})
	reconcileStatuses()
}

func TestNodeOverlay(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "NodeOverlay Status")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(testv1alpha1.CRDs...))
	cloudProvider = fake.NewCloudProvider()
})

var _ = BeforeEach(func() {
	nodePool = test.NodePool()
	nodePoolTwo = test.NodePool()
	cloudProvider.Reset()
	ctx = options.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeOverlay: new(true)}}))
	cs = NewClusterState(ctx, env, cloudProvider)
	// The NodeClass test.NodePool references, whose instance types the env-run instance type feed publishes.
	ExpectApplied(ctx, env.Client, test.DefaultNodeClass())
	evaluation = clusternodeoverlay.NewController(cs.NodeOverlays, cs.NodeOverlayWriters.Validation, cs.NodePools.Reader, cs.InstanceTypes, cs.Adjustments)
	ExpectRegistered(ctx, env, evaluation)
	nodeOverlayController = NewController(env.Clock, env.Overlay, cs.NodeOverlays)

	cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
		fake.NewInstanceType("default-instance-type",
			fake.WithOfferings(cloudprovider.Offering{
				Available:  true,
				Compatible: true,
				Requirements: scheduling.NewLabelRequirements(map[string]string{
					v1.CapacityTypeLabelKey:  "spot",
					corev1.LabelTopologyZone: "test-zone-1",
				}),
				Price: 1.020,
			}),
		),
	})
	ExpectApplied(ctx, env.Client, nodePool)
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("Validation", func() {
	It("should return the same instance type when zero overlay are applied", func() {
		ExpectApplied(ctx, env.Client, nodePool)
		reconcileOverlays()

		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())

		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
		Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
		Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", 1.020))
	})
	It("should pass with a single overlay", func() {
		overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Weight: new(int32(10)),
			},
		})
		ExpectApplied(ctx, env.Client, overlay)
		reconcileOverlays()

		// Check that the condition was set correctly
		updatedOverlay := ExpectExists(ctx, env.APIServer, overlay)
		Expect(updatedOverlay.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
	})
	It("should patch a copy of the store's NodeOverlay, leaving the store's own as it was", func() {
		overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Weight: new(int32(10)),
			},
		})
		ExpectApplied(ctx, env.Client, overlay)
		ExpectReconciled(ctx, evaluation, reconcile.Request{})
		ExpectStoreObjectUnchangedBy(cs.NodeOverlays.Reader, overlay.Name, func() {
			ExpectReconciled(ctx, nodeOverlayController, reconcile.Request{NamespacedName: types.NamespacedName{Name: overlay.Name}})
		})
		Expect(ExpectExists(ctx, env.APIServer, overlay).StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
	})
	Context("Runtime Validation", func() {
		It("should fail validation for invalid requirements values", func() {
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							// Key will fail runtime validation when applying the node overlay.
							// This will be due to the length of the key
							Key:      fmt.Sprintf("test.com.test/test-%s", strings.ToLower(randomdata.Alphanumeric(250))),
							Operator: corev1.NodeSelectorOpExists,
						},
					},
					Weight: new(int32(10)),
				},
			})

			ExpectApplied(ctx, env.Client, overlay)
			reconcileOverlays()

			updatedOverlay := ExpectExists(ctx, env.APIServer, overlay)
			Expect(updatedOverlay.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlay.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("RuntimeValidation"))
		})
		It("should fail validation for invalid capacity values", func() {
			v1.WellKnownResources.Insert(corev1.ResourceName("testResource"))
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("testResource"): resource.MustParse("5"),
					},
					Weight: new(int32(10)),
				},
			})

			ExpectApplied(ctx, env.Client, overlay)
			reconcileOverlays()

			updatedOverlay := ExpectExists(ctx, env.APIServer, overlay)
			Expect(updatedOverlay.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlay.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("RuntimeValidation"))
		})
	})
	Context("Requirements Validations", func() {
		Describe("Instance types Requirements", func() {
			It("should fail when requirements overlays overlap", func() {
				cloudProvider.Reset()
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelArchStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"arm64"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpExists,
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)
				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
			It("should succeed with requirements overlays don't overlap", func() {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("arm-instance-type",
						fake.WithArchitecture("arm64"),
						fake.WithOperatingSystems(string(corev1.Linux), string(corev1.Windows), "darwin"),
					),
					fake.NewInstanceType("amd-instance-type",
						fake.WithArchitecture("amd64"),
						fake.WithOperatingSystems("ios"),
					),
				})
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelArchStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"arm64"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelOSStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"ios"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
		})
		Describe("Offering Requirements", func() {
			BeforeEach(func() {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("default-instance-type",
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 1.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "on-demand",
									corev1.LabelTopologyZone: "test-zone-2",
								}),
								Price: 2.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-3",
								}),
								Price: 3.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "reserved",
									corev1.LabelTopologyZone: "test-zone-4",
								}),
								Price: 4.020,
							},
						),
					),
				})
			})
			It("should fail with requirements overlays overlap on zone", func() {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-1", "test-zone-4"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpExists,
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
			It("should fail with requirements overlays overlap on capacity type", func() {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpExists,
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"spot"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
			It("should succeed with requirements overlays don't overlap", func() {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-6", "test-zone-4"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"spot"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
			It("should fail with requirements overlays overlap", func() {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-1", "test-zone-4"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("1.03"),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"spot"},
							},
						},
						Weight: new(int32(10)),
						Price:  new("23"),
					},
				})
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			})
		})
	})
	Context("Pricing Updates", func() {
		DescribeTable("should fail with conflicting pricing updates overlays with overlapping requirements",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "small-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("1.03")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("23")}}),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+54")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-2")}}),
		)
		DescribeTable("should fail with pricing updates are the same overlays with overlapping requirements",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "small-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("100")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("100")}}),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+100")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+100")}}),
		)
		DescribeTable("should pass with conflicting pricing updates overlays with mutually exclusive requirements",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpNotIn,
								Values:   []string{"default-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("54")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("23")}}),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+54")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-2")}}),
		)
		DescribeTable("should pass with conflicting pricing update overlays with mutually exclusive weights",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
							},
						},
						Weight: new(int32(20)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, overlayA, overlayB)

				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("34")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("2")}}),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-4")}}, v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-2")}}),
		)
	})
	Context("Capacity Adjustment", func() {
		It("should fail with conflicting capacity overlays with overlapping requirements", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "small-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("54"),
					},
				},
			})
			ExpectApplied(ctx, env.Client, overlayA, overlayB)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
		It("should fail with conflicting capacity overlays with multiple overlays", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "conflicting-overlay-1",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "small-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("hugepage-1Gi"): resource.MustParse("2Gi"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "good-overlay-1",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
				},
			})
			overlayC := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "conflicting-overlay-2",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("hugepage-1Gi"): resource.MustParse("3Gi"),
					},
				},
			})
			ExpectApplied(ctx, env.Client, overlayA, overlayB, overlayC)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			updatedOverlayC := ExpectExists(ctx, env.APIServer, overlayC)
			Expect(updatedOverlayC.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
		It("should pass with capacity adjustment are the same overlays with overlapping requirements", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "small-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("54"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("54"),
					},
				},
			})
			ExpectApplied(ctx, env.Client, overlayA, overlayB)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
		It("should pass with conflicting capacity overlays with mutually exclusive requirements", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("54"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpNotIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("5"),
					},
				},
			})

			ExpectApplied(ctx, env.Client, overlayA, overlayB)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
		It("should pass with conflicting capacity overlays with mutually exclusive weights", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("55"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(20)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("5"),
					},
				},
			})

			ExpectApplied(ctx, env.Client, overlayA, overlayB)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
		It("should pass with non conflicting capacity overlays with overlapping requirements", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("55"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(20)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/buz"): resource.MustParse("5"),
					},
				},
			})

			ExpectApplied(ctx, env.Client, overlayA, overlayB)

			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
		})
	})
})

var _ = Describe("Instance Type Controller", func() {
	Context("Price Updates", func() {
		Context("Requirements", func() {
			DescribeTable("should pass with conflicting pricing update overlays with mutually exclusive weights",
				func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
					overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
						Spec: v1alpha1.NodeOverlaySpec{
							Requirements: []v1alpha1.NodeSelectorRequirement{
								{
									Key:      v1.NodePoolLabelKey,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{nodePool.Name},
								},
							},
							Weight: new(int32(10)),
						},
					})
					Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
					ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlay)
					reconcileOverlays()

					instanceTypeList := cloudProvider.InstanceTypesForNodePool(nodePool)
					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					var err error
					instanceTypeList, err = applied(nodePool)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValue))

					instanceTypeList, err = applied(nodePoolTwo)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", 1.020))
				},
				Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}}, 13234.223),
				Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1001.020),
			)
			DescribeTable("should pass with conflicting pricing update overlays for all nodepools",
				func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay, expectedValueOne float64, expectedValueTwo float64) {
					overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
						Spec: v1alpha1.NodeOverlaySpec{
							Requirements: []v1alpha1.NodeSelectorRequirement{
								{
									Key:      v1.NodePoolLabelKey,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{nodePool.Name},
								},
							},
							Weight: new(int32(10)),
						},
					})
					Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
					overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
						Spec: v1alpha1.NodeOverlaySpec{
							Requirements: []v1alpha1.NodeSelectorRequirement{
								{
									Key:      v1.NodePoolLabelKey,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{nodePoolTwo.Name},
								},
							},
							Weight: new(int32(10)),
						},
					})

					Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
					ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlayA, overlayB)
					reconcileOverlays()

					instanceTypeList := cloudProvider.InstanceTypesForNodePool(nodePool)
					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					var err error
					instanceTypeList, err = applied(nodePool)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValueOne))

					instanceTypeList, err = applied(nodePoolTwo)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValueTwo))
				},
				Entry("Price",
					v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}},
					v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("232.11")}},
					13234.223,
					232.11,
				),
				Entry("PriceAdjustment",
					v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}},
					v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+2500")}},
					1001.020,
					2501.020,
				),
			)
			DescribeTable("should only apply pricing updates for nodeclaim spec labels that defined in the overlay requirements",
				func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
					nodePoolTwo.Spec.Template.Labels = lo.Assign(nodePoolTwo.Spec.Template.Labels, map[string]string{
						"test-label": "test-value",
					})
					overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
						Spec: v1alpha1.NodeOverlaySpec{
							Requirements: []v1alpha1.NodeSelectorRequirement{
								{
									Key:      "test-label",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"test-value"},
								},
							},
							Weight: new(int32(10)),
						},
					})
					Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
					ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlay)
					reconcileOverlays()

					instanceTypeList, err := applied(nodePool)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", 1.020))

					instanceTypeList, err = applied(nodePoolTwo)
					Expect(err).To(BeNil())

					Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
					Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
					Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValue))
				},
				Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}}, 13234.223),
				Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1001.020),
			)
		})
		DescribeTable("should not apply pricing updates for invalid overlays",
			func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								// Key will fail runtime validation when applying the node overlay.
								// This will be due to the length of the key
								Key:      fmt.Sprintf("test.com.test/test-%s", strings.ToLower(randomdata.Alphanumeric(250))),
								Operator: corev1.NodeSelectorOpExists,
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlay)
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlay)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValue))
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}}, 1.02),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1.02),
		)
		DescribeTable("should not apply adjustments for overlays that do not overlap with instance types requirements",
			func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type-not-found"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", 1.020))
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}}, 1.02),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1.02),
		)
		DescribeTable("should apply pricing updates for instances types",
			func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("==", expectedValue))
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("13234.223")}}, 13234.223),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1001.020),
		)
		DescribeTable("should apply pricing updates for instances types for capacity type",
			func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("default-instance-type",
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 1.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "on-demand",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 5.020,
							},
						),
					),
				})
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"on-demand"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 2))
				odReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      v1.CapacityTypeLabelKey,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"on-demand"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(odReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(odReq)[0].Price).To(BeNumerically("~", expectedValue))
				spotReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      v1.CapacityTypeLabelKey,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"spot"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(spotReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(spotReq)[0].Price).To(BeNumerically("~", 1.020))
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("12321.32")}}, 12321.32),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1005.020),
		)
		DescribeTable("should apply pricing updates for instances types for availability zone",
			func(changesOverlay v1alpha1.NodeOverlay, expectedValue float64) {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("default-instance-type",
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 1.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-2",
								}),
								Price: 5.020,
							},
						),
					),
				})
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-1"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlay, changesOverlay, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 2))
				zoneOneReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-1"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneOneReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneOneReq)[0].Price).To(BeNumerically("~", expectedValue))
				zoneTwoReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-2"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneTwoReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneTwoReq)[0].Price).To(BeNumerically("~", 5.020))
			},
			Entry("Price", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("121.421")}}, 121.421),
			Entry("PriceAdjustment", v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+1000")}}, 1001.020),
		)
		DescribeTable("should update price updates offerings instance types from multiple overlays",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay, expectedValueOne float64, expectedValueTwo float64, expectedValueThree float64) {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("default-instance-type",
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 1.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "on-demand",
									corev1.LabelTopologyZone: "test-zone-2",
								}),
								Price: 2.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "reserved",
									corev1.LabelTopologyZone: "test-zone-4",
								}),
								Price: 4.020,
							},
						),
					),
				})
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-2", "test-zone-4"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.CapacityTypeLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"spot"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				// should not be valid
				ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 3))
				zoneOneReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-2"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneOneReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneOneReq)[0].Price).To(BeNumerically("~", expectedValueOne))
				zoneTwoReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-4"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneTwoReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneTwoReq)[0].Price).To(BeNumerically("~", expectedValueTwo))
				capacityReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      v1.CapacityTypeLabelKey,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"spot"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(capacityReq))).To(BeNumerically("==", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(capacityReq)[0].Price).To(BeNumerically("~", expectedValueThree))
			},
			Entry("Price",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("121.421")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("165.421")}},
				121.421,
				121.421,
				165.421,
			),
			Entry("PriceAdjustment",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+201")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-0.5")}},
				203.020,
				205.020,
				0.52,
			),
		)
		DescribeTable("should update price updates offerings instance types from multiple overlays with different weights",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay, expectedValueOne float64, expectedValueTwo float64) {
				cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
					fake.NewInstanceType("default-instance-type",
						fake.WithOfferings(
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "spot",
									corev1.LabelTopologyZone: "test-zone-1",
								}),
								Price: 1.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "on-demand",
									corev1.LabelTopologyZone: "test-zone-2",
								}),
								Price: 2.020,
							},
							cloudprovider.Offering{
								Available:  true,
								Compatible: true,
								Requirements: scheduling.NewLabelRequirements(map[string]string{
									v1.CapacityTypeLabelKey:  "reserved",
									corev1.LabelTopologyZone: "test-zone-4",
								}),
								Price: 4.020,
							},
						),
					),
				})
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "a-test-100",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-2"},
							},
						},
						Weight: new(int32(20)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())

				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "b-test-100",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelTopologyZone,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-zone-2", "test-zone-4"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				// should not be valid
				ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 3))
				zoneOneReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-2"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneOneReq))).To(BeNumerically("~", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneOneReq)[0].Price).To(BeNumerically("~", expectedValueOne))
				zoneTwoReq := scheduling.NewNodeSelectorRequirements(corev1.NodeSelectorRequirement{
					Key:      corev1.LabelTopologyZone,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"test-zone-4"},
				})
				Expect(len(instanceTypeList[0].Offerings.Compatible(zoneTwoReq))).To(BeNumerically("~", 1))
				Expect(instanceTypeList[0].Offerings.Compatible(zoneTwoReq)[0].Price).To(BeNumerically("~", expectedValueTwo))
			},
			Entry("Price",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("121.421")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("165.421")}},
				121.421,
				165.421,
			),
			Entry("PriceAdjustment",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+201")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-1.5")}},
				203.020,
				2.520,
			),
		)
		DescribeTable("should not partial apply instance types in a nodepool",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				cloudProvider.SetInstanceTypes(nil)
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "small-instance-type", "gpu-vendor-b-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"small-instance-type", "gpu-vendor-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
				for _, it := range instanceTypeList {
					switch it.Name {
					case "default-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "gpu-vendor-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					case "gpu-vendor-b-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "small-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					}
				}
			},
			Entry("Price",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("382")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("100")}},
			),
			Entry("PriceAdjustment",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-23")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+10")}},
			),
		)
		DescribeTable("should not partial apply for a subset of nodepools",
			func(changesOverlayA v1alpha1.NodeOverlay, changesOverlayB v1alpha1.NodeOverlay) {
				cloudProvider.SetInstanceTypes(nil)
				nodePool = test.ReplaceRequirements(nodePool, v1.NodeSelectorRequirementWithMinValues{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"default-instance-type", "gpu-vendor-instance-type", "gpu-vendor-b-instance-type"},
				})
				nodePoolTwo = test.ReplaceRequirements(test.NodePool(), v1.NodeSelectorRequirementWithMinValues{
					Key:      corev1.LabelInstanceTypeStable,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"gpu-vendor-b-instance-type"},
				})
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-a",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"default-instance-type", "small-instance-type", "gpu-vendor-b-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayA, changesOverlayA, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())

				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					ObjectMeta: metav1.ObjectMeta{
						Name: "overlay-b",
					},
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      corev1.LabelInstanceTypeStable,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"small-instance-type", "gpu-vendor-instance-type"},
							},
						},
						Weight: new(int32(10)),
					},
				})
				Expect(mergo.Merge(overlayB, changesOverlayB, mergo.WithOverride, mergo.WithSliceDeepCopy)).To(Succeed())
				ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlayA, overlayB)
				// Reconcile both overlays
				reconcileOverlays()

				// Check that the conditions were set correctly
				updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
				Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
				Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

				updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
				Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
				for _, it := range instanceTypeList {
					switch it.Name {
					case "default-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "gpu-vendor-b-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "gpu-vendor-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					case "small-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					}
				}

				instanceTypeList, err = applied(nodePoolTwo)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
				for _, it := range instanceTypeList {
					switch it.Name {
					case "default-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "gpu-vendor-b-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeFalse())
					case "gpu-vendor-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					case "small-instance-type":
						Expect(it.IsPricingOverlayApplied()).To(BeTrue())
					}
				}
			},
			Entry("Price",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("382")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{Price: new("100")}},
			),
			Entry("PriceAdjustment",
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("+10")}},
				v1alpha1.NodeOverlay{Spec: v1alpha1.NodeOverlaySpec{PriceAdjustment: new("-23")}},
			),
		)
	})
	Context("Capacity", func() {
		Context("Requirements", func() {
			It("should only apply override for nodepool that defined in the overlay requirements", func() {
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.NodePoolLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{nodePool.Name},
							},
						},
						Capacity: corev1.ResourceList{
							corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
						},
						Weight: new(int32(10)),
					},
				})
				ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				resource, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
				Expect(exist).To(BeTrue())
				Expect(resource).To(BeNumerically("==", 1))

				instanceTypeList = cloudProvider.InstanceTypesForNodePool(nodePoolTwo)
				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				Expect(lo.Keys(instanceTypeList[0].Capacity)).ToNot(ContainElement("smarter-devices/fuse"))
			})
			It("should pass with conflicting capcaity update overlays for all nodepools", func() {
				overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.NodePoolLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{nodePool.Name},
							},
						},
						Capacity: corev1.ResourceList{
							corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
						},
						Weight: new(int32(10)),
					},
				})
				overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      v1.NodePoolLabelKey,
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{nodePoolTwo.Name},
							},
						},
						Capacity: corev1.ResourceList{
							corev1.ResourceName("dumb-devices/bar"): resource.MustParse("2"),
						},
						Weight: new(int32(10)),
					},
				})
				ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlayA, overlayB)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				resourceValue, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
				Expect(exist).To(BeTrue())
				Expect(resourceValue).To(BeNumerically("==", 1))

				instanceTypeList, err = applied(nodePoolTwo)
				Expect(err).To(BeNil())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				resourceValue, exist = instanceTypeList[0].Capacity.Name(corev1.ResourceName("dumb-devices/bar"), resource.DecimalSI).AsInt64()
				Expect(exist).To(BeTrue())
				Expect(resourceValue).To(BeNumerically("==", 2))
			})
			It("should only apply price adjustments for nodeclaim spec labels that defined in the overlay requirements", func() {
				nodePoolTwo.Spec.Template.Labels = lo.Assign(nodePoolTwo.Spec.Template.Labels, map[string]string{
					"test-label": "test-value",
				})
				overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
					Spec: v1alpha1.NodeOverlaySpec{
						Requirements: []v1alpha1.NodeSelectorRequirement{
							{
								Key:      "test-label",
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"test-value"},
							},
						},
						Capacity: corev1.ResourceList{
							corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
						},
						Weight: new(int32(10)),
					},
				})
				ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlay)
				reconcileOverlays()

				instanceTypeList, err := applied(nodePool)
				Expect(err).ToNot(HaveOccurred())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				Expect(lo.Keys(instanceTypeList[0].Capacity)).ToNot(ContainElement("smarter-devices/fuse"))

				instanceTypeList, err = applied(nodePoolTwo)
				Expect(err).ToNot(HaveOccurred())

				Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
				Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
				resource, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
				Expect(exist).To(BeTrue())
				Expect(resource).To(BeNumerically("==", 1))
			})
		})
		It("should not apply capacity adjustments for invalid overlay", func() {
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							// Key will fail runtime validation when applying the node overlay.
							// This will be due to the length of the key
							Key:      fmt.Sprintf("test.com.test/test-%s", strings.ToLower(randomdata.Alphanumeric(250))),
							Operator: corev1.NodeSelectorOpExists,
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(10)),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlay)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).ToNot(HaveOccurred())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
			Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
			Expect(lo.Keys(instanceTypeList[0].Capacity)).ToNot(ContainElement("smarter-devices/fuse"))
		})
		It("should not apply capacity adjustments for instances types that do not overlap", func() {
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type-not-found"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(10)),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlay)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).ToNot(HaveOccurred())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
			Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
			Expect(lo.Keys(instanceTypeList[0].Capacity)).ToNot(ContainElement("smarter-devices/fuse"))
		})
		It("should apply capacity adjustments for instances types", func() {
			overlay := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(10)),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlay)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).ToNot(HaveOccurred())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
			Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
			resource, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
			Expect(exist).To(BeTrue())
			Expect(resource).To(BeNumerically("==", 1))
		})
		It("should update capacity for instance types from multiple overlays", func() {
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
				fake.NewInstanceType("default-instance-type-zone-one",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "spot",
							corev1.LabelTopologyZone: "test-zone-1",
						}),
						Price: 1.020,
					}),
				),
				fake.NewInstanceType("default-instance-type-zone-two",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "on-demand",
							corev1.LabelTopologyZone: "test-zone-2",
						}),
						Price: 2.020,
					}),
				),
				fake.NewInstanceType("default-instance-type-zone-four",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "reserved",
							corev1.LabelTopologyZone: "test-zone-4",
						}),
						Price: 4.020,
					}),
				),
			})
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-2", "test-zone-4"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(10)),
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      v1.CapacityTypeLabelKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"spot"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("hugepages-1Gi"): resource.MustParse("2Gi"),
					},
					Weight: new(int32(10)),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())
			Expect(len(instanceTypeList)).To(BeNumerically("==", 3))

			for _, it := range instanceTypeList {
				if it.Name == "default-instance-type-zone-one" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 1.020))
					resource := it.Capacity.Name(corev1.ResourceName("hugepages-1Gi"), resource.DecimalSI).String()
					Expect(resource).To(Equal("2Gi"))
				}
				if it.Name == "default-instance-type-zone-two" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 2.020))
					resource, exist := it.Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
					Expect(exist).To(BeTrue())
					Expect(resource).To(BeNumerically("==", 1))
				}
				if it.Name == "default-instance-type-zone-four" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 4.020))
					resource, exist := it.Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
					Expect(exist).To(BeTrue())
					Expect(resource).To(BeNumerically("==", 1))
				}
			}
		})
		It("should update capacity for one instance types from multiple overlays", func() {
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
				fake.NewInstanceType("default-instance-type-zone-one",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "spot",
							corev1.LabelTopologyZone: "test-zone-1",
						}),
						Price: 1.020,
					}),
				),
			})
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type-zone-one"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(10)),
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type-zone-one"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("hugepages-1Gi"): resource.MustParse("2Gi"),
					},
					Weight: new(int32(10)),
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())
			Expect(len(instanceTypeList)).To(BeNumerically("==", 1))

			for _, it := range instanceTypeList {
				if it.Name == "default-instance-type-zone-one" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 1.020))
					resourceString := it.Capacity.Name(corev1.ResourceName("hugepages-1Gi"), resource.DecimalSI).String()
					Expect(resourceString).To(Equal("2Gi"))
					resourceNumber, exist := it.Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
					Expect(exist).To(BeTrue())
					Expect(resourceNumber).To(BeNumerically("==", 1))
				}
			}
		})
		It("should update price offerings instance types from multiple overlays with different weights", func() {
			cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{
				fake.NewInstanceType("default-instance-type-zone-one",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "spot",
							corev1.LabelTopologyZone: "test-zone-1",
						}),
						Price: 1.020,
					}),
				),
				fake.NewInstanceType("default-instance-type-zone-two",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "on-demand",
							corev1.LabelTopologyZone: "test-zone-2",
						}),
						Price: 2.020,
					}),
				),
				fake.NewInstanceType("default-instance-type-zone-four",
					fake.WithOfferings(cloudprovider.Offering{
						Available:  true,
						Compatible: true,
						Requirements: scheduling.NewLabelRequirements(map[string]string{
							v1.CapacityTypeLabelKey:  "reserved",
							corev1.LabelTopologyZone: "test-zone-4",
						}),
						Price: 4.020,
					}),
				),
			})
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-2"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
					},
					Weight: new(int32(20)),
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelTopologyZone,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"test-zone-2", "test-zone-4"},
						},
					},
					Capacity: corev1.ResourceList{
						corev1.ResourceName("hugepages-1Gi"): resource.MustParse("2Gi"),
					},
					Weight: new(int32(10)),
				},
			})
			// should not be valid
			ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
			reconcileOverlays()

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())
			Expect(len(instanceTypeList)).To(BeNumerically("==", 3))

			for _, it := range instanceTypeList {
				if it.Name == "default-instance-type-zone-two" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 2.020))
					resource, exist := it.Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
					Expect(exist).To(BeTrue())
					Expect(resource).To(BeNumerically("==", 1))
				}
				if it.Name == "default-instance-type-zone-four" {
					Expect(len(it.Offerings)).To(BeNumerically("==", 1))
					Expect(it.Offerings[0].Price).To(BeNumerically("~", 4.020))
					resource := it.Capacity.Name(corev1.ResourceName("hugepages-1Gi"), resource.DecimalSI).String()
					Expect(resource).To(Equal("2Gi"))
				}
			}
		})
		It("should apply higher weight overlay when multiple overlays match the same instance type", func() {
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("5"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type"},
						},
					},
					Weight: new(int32(20)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("99"),
					},
				},
			})

			ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
			reconcileOverlays()

			// Both overlays should pass validation since they have different weights
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())
			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
			// The higher weight overlay (overlayB with weight 20) should take precedence
			fuseResource, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
			Expect(exist).To(BeTrue())
			Expect(fuseResource).To(BeNumerically("==", 99))
		})
		It("should that there is not a partial application for instance types", func() {
			cloudProvider.SetInstanceTypes(nil)
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "small-instance-type", "gpu-vendor-b-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/buz"): resource.MustParse("54"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"small-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/buz"): resource.MustParse("21"),
					},
				},
			})
			ExpectApplied(ctx, env.Client, nodePool, overlayA, overlayB)
			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
			for _, it := range instanceTypeList {
				switch it.Name {
				case "default-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "gpu-vendor-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				case "gpu-vendor-b-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "small-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				}
			}
		})
		It("should that there is not a partial application for nodepools", func() {
			cloudProvider.SetInstanceTypes(nil)
			nodePool = test.ReplaceRequirements(nodePool, v1.NodeSelectorRequirementWithMinValues{
				Key:      corev1.LabelInstanceTypeStable,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{"default-instance-type", "gpu-vendor-instance-type", "gpu-vendor-b-instance-type"},
			})
			nodePoolTwo := test.ReplaceRequirements(test.NodePool(), v1.NodeSelectorRequirementWithMinValues{
				Key:      corev1.LabelInstanceTypeStable,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{"gpu-vendor-b-instance-type"},
			})
			overlayA := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-a",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"default-instance-type", "small-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/buz"): resource.MustParse("54"),
					},
				},
			})
			overlayB := test.NodeOverlay(v1alpha1.NodeOverlay{
				ObjectMeta: metav1.ObjectMeta{
					Name: "overlay-b",
				},
				Spec: v1alpha1.NodeOverlaySpec{
					Requirements: []v1alpha1.NodeSelectorRequirement{
						{
							Key:      corev1.LabelInstanceTypeStable,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"small-instance-type", "gpu-vendor-instance-type"},
						},
					},
					Weight: new(int32(10)),
					Capacity: corev1.ResourceList{
						corev1.ResourceName("smarter-devices/buz"): resource.MustParse("21"),
					},
				},
			})

			ExpectApplied(ctx, env.Client, nodePool, nodePoolTwo, overlayA, overlayB)
			// Reconcile both overlays
			reconcileOverlays()

			// Check that the conditions were set correctly
			updatedOverlayA := ExpectExists(ctx, env.APIServer, overlayA)
			Expect(updatedOverlayA.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeFalse())
			Expect(updatedOverlayA.StatusConditions().Get(v1alpha1.ConditionTypeValidationSucceeded).Reason).To(Equal("Conflict"))

			updatedOverlayB := ExpectExists(ctx, env.APIServer, overlayB)
			Expect(updatedOverlayB.StatusConditions().IsTrue(v1alpha1.ConditionTypeValidationSucceeded)).To(BeTrue())

			instanceTypeList, err := applied(nodePool)
			Expect(err).To(BeNil())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
			for _, it := range instanceTypeList {
				switch it.Name {
				case "default-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "gpu-vendor-b-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "gpu-vendor-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				case "small-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				}
			}

			instanceTypeList, err = applied(nodePool)
			Expect(err).To(BeNil())

			Expect(len(instanceTypeList)).To(BeNumerically("==", 6))
			for _, it := range instanceTypeList {
				switch it.Name {
				case "default-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "gpu-vendor-b-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeFalse())
				case "gpu-vendor-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				case "small-instance-type":
					Expect(it.IsCapacityOverlayApplied()).To(BeTrue())
				}
			}
		})
	})
	It("should apply pricing and capacity adjustment from two overlays on the same instance type", func() {
		overlayPrice := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				PriceAdjustment: new("+1000.0"),
				Weight:          new(int32(10)),
			},
		})
		overlayCapacity := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Capacity: corev1.ResourceList{
					corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
				},
				Weight: new(int32(10)),
			},
		})
		ExpectApplied(ctx, env.Client, nodePool, overlayPrice, overlayCapacity)
		reconcileOverlays()

		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())

		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
		Expect(len(instanceTypeList[0].Offerings)).To(BeNumerically("==", 1))
		Expect(instanceTypeList[0].Offerings[0].Price).To(BeNumerically("~", 1001.020))
		resource, exist := instanceTypeList[0].Capacity.Name(corev1.ResourceName("smarter-devices/fuse"), resource.DecimalSI).AsInt64()
		Expect(exist).To(BeTrue())
		Expect(resource).To(BeNumerically("==", 1))
	})
	It("should have an empty instance types set when cloudprovider does not return instance types", func() {
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{})
		overlayPrice := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Capacity: corev1.ResourceList{
					corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
				},
				Weight: new(int32(10)),
			},
		})

		ExpectApplied(ctx, env.Client, nodePool, overlayPrice)
		reconcileOverlays()

		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 0))
	})
	It("should have an empty instance types set when cloudprovider return an error", func() {
		// The provider fails for the NodePool's NodeClass from the start, so its instance types are never published.
		cloudProvider.SetErrorForNodeClass("erroring", fmt.Errorf("test error"))
		nodePool = withNodeClass(test.NodePool(), "erroring")
		overlayPrice := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Capacity: corev1.ResourceList{
					corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
				},
				Weight: new(int32(10)),
			},
		})
		ExpectApplied(ctx, env.Client, nodePool, overlayPrice)
		// Reconcile returns the per-NodePool errors as a multierr so they
		// get surfaced by controller-runtime, but the healthy pools are
		// still evaluated and the store is still updated.
		reconcileOverlaysFailed()

		// The failing pool's instance types aren't synced
		instanceTypeList, err := applied(nodePool)
		Expect(err).ToNot(BeNil())
		Expect(errors.Is(err, errUnevaluated)).To(BeTrue())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 0))
	})
	It("should not return instance type requirements with nodepool, nodeclass, and custom nodepool labels", func() {
		nodePool.Spec.Template.Labels = lo.Assign(nodePool.Spec.Template.Labels, map[string]string{
			"test-label": "test-value",
		})
		overlayPrice := test.NodeOverlay(v1alpha1.NodeOverlay{
			Spec: v1alpha1.NodeOverlaySpec{
				Requirements: []v1alpha1.NodeSelectorRequirement{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"default-instance-type"},
					},
				},
				Capacity: corev1.ResourceList{
					corev1.ResourceName("smarter-devices/fuse"): resource.MustParse("1"),
				},
				Weight: new(int32(10)),
			},
		})
		ExpectApplied(ctx, env.Client, nodePool, overlayPrice)
		reconcileOverlays()

		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
		Expect(instanceTypeList[0].Requirements.Keys()).NotTo(ContainElement(v1.NodePoolLabelKey))
		Expect(instanceTypeList[0].Requirements.Keys()).NotTo(ContainElement(v1.NodeClassLabelKey(nodePool.Spec.Template.Spec.NodeClassRef.GroupKind())))
		Expect(instanceTypeList[0].Requirements.Keys()).NotTo(ContainElements(lo.Keys(nodePool.Spec.Template.Labels)))
	})
})

var _ = Describe("Failure Isolation", func() {
	It("should evaluate healthy NodePools when one NodePool's NodeClass fails InstanceTypes", func() {
		// Inject an error for only the broken NodePool's NodeClass, from the start
		cloudProvider.SetErrorForNodeClass("broken", fmt.Errorf("resolving node class, AKSNodeClass not found"))
		// Create a second NodePool that will fail
		brokenNodePool := withNodeClass(test.NodePool(), "broken")
		ExpectApplied(ctx, env.Client, nodePool, brokenNodePool)

		// Reconcile returns the aggregated per-NodePool errors so they
		// are logged by controller-runtime, which handles requeue via the
		// rate limiter.
		reconcileOverlaysFailed()

		// The healthy NodePool should be evaluated and usable
		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))

		// The broken NodePool's instance types aren't synced, so it isn't evaluated
		brokenInstanceTypes, err := applied(brokenNodePool)
		Expect(brokenInstanceTypes).To(BeEmpty())
		Expect(err).ToNot(BeNil())
		Expect(errors.Is(err, errUnevaluated)).To(BeTrue())
	})
	It("should update the store even when one NodePool fails", func() {
		cloudProvider.SetErrorForNodeClass("broken", fmt.Errorf("resolving node class, AKSNodeClass not found"))
		brokenNodePool := withNodeClass(test.NodePool(), "broken")
		ExpectApplied(ctx, env.Client, nodePool, brokenNodePool)

		// Before reconcile, healthy pool should be unevaluated
		_, err := applied(nodePool)
		Expect(err).ToNot(BeNil())
		Expect(errors.Is(err, errUnevaluated)).To(BeTrue())

		// After reconcile, healthy pool should be evaluated despite broken pool.
		// The reconciler returns the per-NodePool error as a multierr.
		reconcileOverlaysFailed()

		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))
	})
	It("should not requeue when all NodePools succeed", func() {
		ExpectApplied(ctx, env.Client, nodePool)

		result := reconcileOverlays()

		// No failures: the controller wakes on its inputs rather than polling
		Expect(result).To(Equal(reconcile.Result{}))
	})
	It("should recover when a previously failing NodePool becomes healthy", func() {
		// First reconcile: one pool fails, so the reconciler returns the
		// multierr and controller-runtime handles requeue via rate limiter.
		cloudProvider.SetErrorForNodeClass("broken", fmt.Errorf("resolving node class, AKSNodeClass not found"))
		brokenNodePool := withNodeClass(test.NodePool(), "broken")
		ExpectApplied(ctx, env.Client, nodePool, brokenNodePool)
		reconcileOverlaysFailed()

		// Verify broken pool is unevaluated
		_, err := applied(brokenNodePool)
		Expect(err).ToNot(BeNil())
		Expect(errors.Is(err, errUnevaluated)).To(BeTrue())

		// Fix the broken pool (transient error resolved)
		cloudProvider.SetErrorForNodeClass("broken", nil)

		// Second reconcile, once the feed publishes the NodeClass's instance types: all pools succeed
		result := reconcileOverlays()
		Expect(result).To(Equal(reconcile.Result{}))

		// Both pools should now be evaluated
		instanceTypeList, err := applied(nodePool)
		Expect(err).To(BeNil())
		Expect(len(instanceTypeList)).To(BeNumerically("==", 1))

		brokenInstanceTypes, err := applied(brokenNodePool)
		Expect(err).To(BeNil())
		Expect(len(brokenInstanceTypes)).To(BeNumerically("==", 1))
	})
})
