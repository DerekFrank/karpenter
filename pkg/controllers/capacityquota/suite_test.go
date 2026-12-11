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

package capacityquota_test

import (
	"context"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	clustercapacityquota "sigs.k8s.io/karpenter/pkg/cluster/capacityquota"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/karpenter/pkg/apis"
	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/capacityquota"
	coreoptions "sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	controller    *capacityquota.Controller
	ctx           context.Context
	env           *test.Environment
	cloudProvider *fake.CloudProvider
	quotas        *clustercapacityquota.Store
)

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "CapacityQuota")
}

var _ = BeforeSuite(func() {
	ctx = coreoptions.ToContext(ctx, test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{CapacityQuota: new(true)}}))
	cloudProvider = fake.NewCloudProvider()
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
})

var _ = BeforeEach(func() {
	quotas = NewClusterState(ctx, env, cloudProvider).CapacityQuotas
	controller = capacityquota.NewController(env.Clock, env.Overlay, quotas)
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

func capacityQuota(selector *metav1.LabelSelector) *autoscalingv1beta1.CapacityQuota {
	return &autoscalingv1beta1.CapacityQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "q"},
		Spec: autoscalingv1beta1.CapacityQuotaSpec{Selector: selector, Limits: autoscalingv1beta1.CapacityQuotaLimits{
			Resources: autoscalingv1beta1.ResourceList{autoscalingv1beta1.ResourceCPU: resource.MustParse("8")},
		}},
	}
}

// selectorValid returns the CapacityQuota's SelectorValid condition, as the API server holds it.
func selectorValid(q *autoscalingv1beta1.CapacityQuota) *metav1.Condition {
	GinkgoHelper()
	q = ExpectExists(ctx, env.Client, q)
	return apimeta.FindStatusCondition(q.Status.Conditions, autoscalingv1beta1.SelectorValidCondition)
}

var invalid = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "team", Operator: "Bogus"}}}

var _ = Describe("CapacityQuota status", func() {
	It("should report a valid selector, which cluster state enforces", func() {
		q := capacityQuota(&metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}})
		ExpectApplied(ctx, env.Client, q)
		Expect(clustercapacityquota.Quotas(quotas.Reader)).To(HaveLen(1), "applying the CapacityQuota enforces it")
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(q))
		cond := selectorValid(q)
		Expect(cond).ToNot(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal(capacityquota.ReasonSelectorValid))
		Expect(cond.ObservedGeneration).To(Equal(q.Generation))
	})
	It("should patch a copy of the store's CapacityQuota, leaving the store's own as it was", func() {
		q := capacityQuota(&metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}})
		ExpectApplied(ctx, env.Client, q)
		ExpectStoreObjectUnchangedBy(quotas.Reader, q.Name, func() {
			ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(q))
		})
		Expect(selectorValid(q).Status).To(Equal(metav1.ConditionTrue))
	})
	It("should report an invalid selector, which cluster state doesn't enforce, until it's fixed", func() {
		q := capacityQuota(invalid)
		ExpectApplied(ctx, env.Client, q)
		Expect(clustercapacityquota.Quotas(quotas.Reader)).To(BeEmpty(), "enforced an invalid selector")
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(q))
		cond := selectorValid(q)
		Expect(cond).ToNot(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(capacityquota.ReasonInvalidSelector))
		Expect(cond.Message).To(ContainSubstring("Bogus"))

		q = ExpectExists(ctx, env.Client, q)
		q.Spec.Selector = nil
		ExpectApplied(ctx, env.Client, q)
		Expect(clustercapacityquota.Quotas(quotas.Reader)).To(HaveLen(1))
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(q))
		cond = selectorValid(q)
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.ObservedGeneration).To(Equal(q.Generation))
	})
	It("should leave the quota enforced as it was across its own status patch", func() {
		q := capacityQuota(nil)
		ExpectApplied(ctx, env.Client, q)
		enforced := clustercapacityquota.Quotas(quotas.Reader)
		Expect(enforced).To(HaveLen(1))
		ExpectReconcileSucceeded(ctx, controller, client.ObjectKeyFromObject(q))
		Eventually(func(g Gomega) {
			e, ok := quotas.Get(q.Name)
			g.Expect(ok).To(BeTrue())
			g.Expect(apimeta.FindStatusCondition(e.Object.Status.Conditions, autoscalingv1beta1.SelectorValidCondition)).ToNot(BeNil())
		}).Should(Succeed())
		Expect(clustercapacityquota.Quotas(quotas.Reader)[0]).To(BeIdenticalTo(enforced[0]), "a status patch rebuilt the enforced quota")
		Expect(quotas.Synced()).To(BeTrue())
	})
})
