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

//nolint:revive
package expectations

import (
	"context"

	"github.com/awslabs/operatorpkg/object"
	. "github.com/onsi/ginkgo/v2" //nolint:revive
	. "github.com/onsi/gomega"    //nolint:revive
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclass/instancetypes"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
)

// publisher is the cluster state a suite publishes its instance types into, and the instance type feed that publishes
// them, as it does under the manager. A suite sets it with UseInstanceTypeFeed in each BeforeEach that builds cluster
// state.
var publisher *struct {
	state karpentercluster.State
	feed  *instancetypes.Controller
}

// UseInstanceTypeFeed makes ExpectApplied of a NodePool or a NodeClass, ExpectProvisioned and
// ExpectInstanceTypesPublished publish cloudProvider's instance types into s, reconciling an instance type feed as the
// manager runs it on each change. Under the manager the feed wakes on the NodeClass and NodePool stores and on the
// provider's changes; a suite has no manager, and the fake provider's instance types change by assignment, so a suite
// that reads instance types sets this once it builds s.
func UseInstanceTypeFeed(s karpentercluster.State, cloudProvider cloudprovider.CloudProvider) {
	publisher = &struct {
		state karpentercluster.State
		feed  *instancetypes.Controller
	}{state: s, feed: instancetypes.NewController(cloudProvider, s.NodeClasses, s.NodePoolState, s.InstanceTypePublisher)}
}

// ExpectInstanceTypesPublished publishes the provider's current instance types for every NodeClass a NodePool
// references, as the feed does once it's woken. A NodePool's TestNodeClass that the suite didn't create is created, at
// generation 1, as a user creates the NodeClass a NodePool references. It waits for each NodeClass's count of the
// NodePools that reference it, which the feed asks the provider by, then reconciles the feed for each NodeClass the
// stores hold, so that a NodeClass no NodePool references any more drops its instance types. It does nothing in a suite
// that hasn't called UseInstanceTypeFeed.
func ExpectInstanceTypesPublished(ctx context.Context, c client.Client) {
	GinkgoHelper()
	if publisher == nil {
		return
	}
	s, feed := &publisher.state, publisher.feed
	nodePools := &v1.NodePoolList{}
	Expect(c.List(ctx, nodePools)).To(Succeed())
	referenced := map[v1.NodeClassReference]bool{}
	testNodeClass := object.GVK(&testv1alpha1.TestNodeClass{}).GroupKind()
	for i := range nodePools.Items {
		ref := nodePools.Items[i].Spec.Template.Spec.NodeClassRef
		if ref == nil || referenced[*ref] {
			continue
		}
		referenced[*ref] = true
		if ref.GroupKind() != testNodeClass {
			continue
		}
		nodeClass := test.NodeClass(testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name}})
		if err := c.Create(ctx, nodeClass); !errors.IsAlreadyExists(err) {
			Expect(err).ToNot(HaveOccurred())
		}
	}
	Eventually(func(g Gomega) {
		for ref := range referenced {
			e, ok := s.NodeClasses.Get(ref)
			if ref.GroupKind() == testNodeClass {
				g.Expect(ok).To(BeTrue(), "NodeClass %s isn't in cluster state", ref.Name)
			}
			if ok {
				g.Expect(e.Derived.NodePools).To(BeNumerically(">", 0), "NodeClass %s doesn't count its NodePools", ref.Name)
			}
		}
	}).Should(Succeed())
	names := map[string]bool{}
	for ref := range s.NodeClasses.List() {
		names[ref.Name] = true
	}
	for name := range names {
		// A write of the published generation that conflicts with a change of the NodeClass requeues, as under the
		// manager.
		for range 3 {
			if result, _ := feed.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}); !result.Requeue { //nolint:staticcheck // the feed requeues with backoff
				break
			}
		}
	}
}

// publishesInstanceTypes returns whether applying objects changes what the feed publishes: a NodePool, whose NodeClass
// it may come to reference, or a NodeClass.
func publishesInstanceTypes(objects []client.Object) bool {
	for _, o := range objects {
		switch o.(type) {
		case *v1.NodePool, *testv1alpha1.TestNodeClass:
			return true
		}
	}
	return false
}
