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

package controllers_test

import (
	"context"
	"fmt"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	"k8s.io/client-go/kubernetes/scheme"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"sigs.k8s.io/karpenter/pkg/apis"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/controllers"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var env *test.Environment

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controllers")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = Describe("NewControllers", func() {
	// Every controller's Register builds its sources, so one that panics or errs at construction, such as a Wake of a
	// source that isn't a store's, fails here rather than once the operator starts.
	DescribeTable("should register every controller it wires, with every feature gate on",
		func(legacyNodeRepair, disableClusterStateObservability bool) {
			ctx := options.ToContext(ctx, test.Options(test.OptionsFields{
				DisableClusterStateObservability: lo.ToPtr(disableClusterStateObservability),
				IgnoreDRARequests:                lo.ToPtr(false),
				LegacyNodeRepair:                 lo.ToPtr(legacyNodeRepair),
				FeatureGates: test.FeatureGates{
					NodeRepair:                lo.ToPtr(true),
					ReservedCapacity:          lo.ToPtr(true),
					SpotToSpotConsolidation:   lo.ToPtr(true),
					NodeOverlay:               lo.ToPtr(true),
					StaticCapacity:            lo.ToPtr(true),
					CapacityBuffer:            lo.ToPtr(true),
					CapacityQuota:             lo.ToPtr(true),
					TerminateFirstDrift:       lo.ToPtr(true),
					TerminateFirstRepair:      lo.ToPtr(true),
					PodDeletionCostManagement: lo.ToPtr(true),
					PredictionEnabled:         lo.ToPtr(true),
					NodePoolDriftBackoff:      lo.ToPtr(true),
				},
			}))
			cloudProvider := fake.NewCloudProvider()
			cloudProvider.Reset()
			Expect(cloudProvider.RepairPolicies()).ToNot(BeEmpty(), "the repair controllers are wired only with repair policies")
			// The manager never starts: Register only builds each controller and its sources.
			m, err := controllerruntime.NewManager(env.Config, controllerruntime.Options{
				Scheme:     scheme.Scheme,
				Metrics:    metricsserver.Options{BindAddress: "0"},
				Controller: config.Controller{SkipNameValidation: lo.ToPtr(true)},
			})
			Expect(err).ToNot(HaveOccurred())
			// Cluster state is built as the operator builds it, with the repair policy matcher node repair reads, and without
			// the env-run instance type feed: the manager runs the production one.
			s := NewClusterState(ctx, env, cloudProvider, WithoutInstanceTypeFeed(),
				WithClusterOptions(cluster.WithRepairPolicyMatcher(lo.Must(repair.NewPolicyMatcher(ctx, cloudProvider)))))
			Expect(s.Register(m)).To(Succeed())
			cs := controllers.NewControllers(ctx, m, env.Clock, env.Overlay, test.NewEventRecorder(), cloudProvider, s,
				prediction.NewStore(env.Client), controllers.WithVPAPrediction())
			Expect(cs).ToNot(BeEmpty())
			for _, c := range cs {
				Expect(func() {
					Expect(c.Register(ctx, m)).To(Succeed(), fmt.Sprintf("registering %T", c))
				}).ToNot(Panic(), fmt.Sprintf("registering %T", c))
			}
		},
		Entry("with node repair as a disruption method and the cluster state metrics", false, false),
		// The metrics controllers register their collectors once per process, so the second build leaves them out.
		Entry("with legacy node repair", true, true),
	)
})
