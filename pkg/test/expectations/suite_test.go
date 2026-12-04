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

package expectations

import (
	"context"
	"errors"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context
var env *test.Environment
var cloudProvider *fake.CloudProvider

func TestExpectations(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Expectations")
}

var _ = BeforeSuite(func() {
	env = test.NewEnvironment(test.WithCRDs(apis.CRDs...), test.WithCRDs(v1alpha1.CRDs...))
	ctx = options.ToContext(ctx, test.Options())
	cloudProvider = fake.NewCloudProvider()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed(), "Failed to stop environment")
})

var _ = AfterEach(func() {
	ExpectCleanedUp(ctx, env.Client)
	cloudProvider.Reset()
})

// feedOf returns the env-run instance type feed of s.
func feedOf(s karpentercluster.State) *instanceTypeFeed {
	GinkgoHelper()
	for _, a := range env.Client.(*test.SyncingClient).Awaiters() {
		if f, ok := a.(*instanceTypeFeed); ok && f.state.NodeClasses == s.NodeClasses {
			return f
		}
	}
	Fail("the cluster state runs no instance type feed")
	return nil
}

var _ = Describe("NewClusterState", func() {
	var nodeClass *v1alpha1.TestNodeClass
	var nodePool *v1.NodePool
	var ref v1.NodeClassReference
	BeforeEach(func() {
		nodeClass = test.NodeClass()
		nodePool = test.NodePool()
		nodePool.Spec.Template.Spec.NodeClassRef.Name = nodeClass.Name
		ref = *nodePool.Spec.Template.Spec.NodeClassRef
	})
	published := func(s karpentercluster.State) bool {
		e, ok := s.NodeClasses.Get(ref)
		return ok && karpentercluster.Published(e)
	}
	It("should return a write of a NodePool once the instance type feed publishes its NodeClass", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(published(s)).To(BeTrue())
		its, ok := s.InstanceTypes.NodePool(nodePool)
		Expect(ok).To(BeTrue())
		Expect(its).To(HaveLen(len(fake.DefaultInstanceTypes())))
	})
	It("should return a provider setter once the feed publishes its change", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		cloudProvider.SetInstanceTypesForNodeClass(nodeClass.Name, []*cloudprovider.InstanceType{fake.NewInstanceType("only")})
		its, ok := s.InstanceTypes.NodePool(nodePool)
		Expect(ok).To(BeTrue())
		Expect(its).To(HaveLen(1))
		Expect(its[0].Name).To(Equal("only"))
	})
	It("should return a write at once when the provider fails for the NodeClass, which stays unpublished", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		cloudProvider.SetErrorForNodeClass(nodeClass.Name, errors.New("unavailable"))
		start := time.Now()
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
		// Once the provider recovers, the setter returns once the NodeClass is published.
		cloudProvider.SetErrorForNodeClass(nodeClass.Name, nil)
		Expect(published(s)).To(BeTrue())
	})
	It("should return a write at once while the provider is behind the NodeClass, which stays unpublished", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		cloudProvider.SetObservedGeneration(nodeClass.Name, 0)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
		cloudProvider.ClearObservedGeneration(nodeClass.Name)
		Expect(published(s)).To(BeTrue())
	})
	It("should return a NodePool's removal once the feed drops its NodeClass", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Expect(published(s)).To(BeTrue())
		ExpectDeleted(ctx, env.Client, nodePool)
		e, ok := s.NodeClasses.Get(ref)
		Expect(ok).To(BeTrue())
		Expect(e.Intent.Published.Value).To(BeZero())
	})
	It("should run no reconcile of the instance type feed once State.Close returns", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		f := feedOf(s)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		s.Close()
		reconciles := f.started.Load()
		Expect(reconciles).ToNot(BeZero())
		// Each would wake a running feed.
		cloudProvider.SetInstanceTypes([]*cloudprovider.InstanceType{fake.NewInstanceType("after")})
		stored := nodeClass.DeepCopy()
		nodeClass.Labels = map[string]string{"changed": "true"}
		Expect(env.Client.Patch(ctx, nodeClass, client.MergeFrom(stored))).To(Succeed())
		Consistently(f.started.Load, time.Second).Should(Equal(reconciles))
	})
	It("should run no instance type feed WithoutInstanceTypeFeed", func() {
		s := NewClusterState(ctx, env, cloudProvider, WithoutInstanceTypeFeed())
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		Consistently(func() bool { return published(s) }, time.Second).Should(BeFalse())
	})
	It("should name the NodeClass, its generation and Published when a publish times out", func() {
		s := NewClusterState(ctx, env, cloudProvider)
		ExpectApplied(ctx, env.Client, nodeClass, nodePool)
		f := feedOf(s)
		timeout, cancel := context.WithTimeout(ctx, 0)
		defer cancel()
		// A publish that hasn't settled since the latest reconcile started.
		err := f.await(timeout, []v1.NodeClassReference{ref}, f.started.Load())
		Expect(err).To(MatchError(ContainSubstring("NodeClass " + nodeClass.Name + " (generation 1, Published 1)")))
	})
})
