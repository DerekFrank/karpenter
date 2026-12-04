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
	"slices"
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/option"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/persistentvolumeclaim/driver"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var env *test.Environment
var cs karpentercluster.State
var pvcDriverController *driver.Controller
var cloudProvider *fake.CloudProvider
var nodePool *v1.NodePool

const csiProvider = "fake.csi.provider"

// withoutInstanceTypeFeed labels a container whose specs reconcile the instance type feed themselves: the suite builds
// their cluster state WithoutInstanceTypeFeed, so that no env-run feed publishes into it.
var withoutInstanceTypeFeed = Label("without-instance-type-feed")

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Cluster")
}

// The suite runs against the envtest API server: each spec builds cluster state over env.Overlay, as the operator does,
// writes through env.Client, and closes the State it built.
var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...), test.WithConfigOptions(func(config *rest.Config) {
		config.QPS = -1
	}))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
	karpentercluster.UseEnvironment(env)
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = BeforeEach(func() {
	env.Clock.SetTime(time.Now())
	cloudProvider.SetInstanceTypes(fake.InstanceTypesAssorted())
	var opts []option.Function[ClusterStateOptions]
	if slices.Contains(CurrentSpecReport().Labels(), withoutInstanceTypeFeed[0]) {
		opts = append(opts, WithoutInstanceTypeFeed())
	}
	cs = NewClusterState(ctx, env, cloudProvider, opts...)
	pvcDriverController = driver.NewController(env.Overlay, cs.PVCs)
	nodePool = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "default"}})
	// The NodePool's NodeClass, which the env-run instance type feed publishes the provider's instance types of.
	ExpectApplied(ctx, env.Client, test.DefaultNodeClass(), nodePool)
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})
