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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"github.com/awslabs/operatorpkg/object"
	"github.com/awslabs/operatorpkg/reasonable"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2" //nolint:revive
	. "github.com/onsi/gomega"    //nolint:revive
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/test"
)

// publishTimeout bounds a write's wait for the offering source to resolve the NodeClass it writes, as a write's sync
// timeout bounds a write's.
const publishTimeout = 30 * time.Second

// instanceTypeFeed is the production NodeClass controller (instancetype.Controller), which hands the provider's
// offering source each NodeClass, that NewClusterState runs against a spec's cluster state, as the manager runs it: a
// controller-runtime controller, unmanaged, woken by the controller's own Sources, the NodeClass stores. It's also the
// env.Client Awaiter that makes a write of a NodeClass return once the source has resolved it. The cluster state's
// stores follow what the source resolves, on the goroutine that resolves it, so a setter of the fake provider, which
// resolves each NodeClass the source observed again, returns once cluster state holds its change.
type instanceTypeFeed struct {
	state      karpentercluster.State
	provider   cloudprovider.CloudProvider
	controller *instancetype.Controller
	// started counts the reconciles started and returned those that returned.
	started  atomic.Uint64
	returned atomic.Uint64
}

// Reconcile reconciles the NodeClass controller, counting the reconcile.
func (f *instanceTypeFeed) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	f.started.Add(1)
	defer f.returned.Add(1)
	return f.controller.Reconcile(ctx, req)
}

// PublishInstanceTypes has the cloud provider's offering source resolve the NodeClasses named name, into s, as one
// reconcile of the NodeClass controller does, for a benchmark or a spec that runs no controller.
func PublishInstanceTypes(ctx context.Context, s karpentercluster.State, cloudProvider cloudprovider.CloudProvider, name string) error {
	feed := instancetype.NewController(cloudProvider.Offerings(), s.NodeClasses)
	_, err := feed.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	return err
}

// startInstanceTypeFeed runs the NodeClass controller of s until the func it returns is called, which returns once no
// reconcile runs and none will, and may be called more than once.
func startInstanceTypeFeed(ctx context.Context, env *test.Environment, cloudProvider cloudprovider.CloudProvider, s karpentercluster.State) (*instanceTypeFeed, func()) {
	GinkgoHelper()
	f := &instanceTypeFeed{
		state:      s,
		provider:   cloudProvider,
		controller: instancetype.NewController(cloudProvider.Offerings(), s.NodeClasses),
	}
	c, err := controller.NewTypedUnmanaged[reconcile.Request](f.controller.Name(), controller.TypedOptions[reconcile.Request]{
		Reconciler:              f,
		RateLimiter:             reasonable.RateLimiter(),
		MaxConcurrentReconciles: 10,
		// Each spec runs its own.
		SkipNameValidation: new(true),
	})
	Expect(err).ToNot(HaveOccurred())
	for _, src := range f.controller.Sources() {
		Expect(c.Watch(src)).To(Succeed())
	}
	removeAwaiter := env.Client.(*test.SyncingClient).AddAwaiter(f)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := c.Start(ctx); err != nil {
			fmt.Fprintf(GinkgoWriter, "the nodeclass controller stopped, %s\n", err)
		}
	}()
	var once sync.Once
	return f, func() {
		once.Do(func() {
			removeAwaiter()
			cancel()
			<-done
		})
	}
}

// AwaitWrite returns once a NodeClass written is resolved, if there's something to wait for (see unresolved). A
// write of anything else, a NodePool included, returns at once: whether a NodeClass is resolved doesn't depend on
// the NodePools that reference it.
func (f *instanceTypeFeed) AwaitWrite(ctx context.Context, obj client.Object) error {
	gk := object.GVK(obj).GroupKind()
	if !lo.ContainsBy(f.provider.GetSupportedNodeClasses(), func(nc status.Object) bool { return object.GVK(nc).GroupKind() == gk }) {
		return nil
	}
	return f.await(ctx, []v1.NodeClassReference{{Group: gk.Group, Kind: gk.Kind, Name: obj.GetName()}})
}

// awaitPublished returns once each NodeClass the stores hold is resolved, if there's something to wait for: a State
// built over NodePools and NodeClasses the API server already holds is returned once they are.
func (f *instanceTypeFeed) awaitPublished(ctx context.Context) {
	GinkgoHelper()
	var refs []v1.NodeClassReference
	for ref := range nodeclass.List(f.state.NodeClasses) {
		refs = append(refs, ref)
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	Expect(f.await(ctx, refs)).To(Succeed())
}

// await polls until no NodeClass of refs is unresolved, or fails once ctx is done, naming each that is.
func (f *instanceTypeFeed) await(ctx context.Context, refs []v1.NodeClassReference) error {
	for interval := time.Millisecond; ; interval = min(interval*3/2, 20*time.Millisecond) {
		var waiting []string
		for _, ref := range refs {
			if w := f.unresolved(ref); w != "" {
				waiting = append(waiting, w)
			}
		}
		if len(waiting) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the offering source to resolve %s, %w", strings.Join(waiting, "; "), ctx.Err())
		case <-time.After(interval):
		}
	}
}

// unresolved describes what a writer waits for of the NodeClass ref names, or returns "" when there's nothing to wait
// for. There's something to wait for only when the stores hold the NodeClass and the provider doesn't hold its
// resolution (HoldInstanceTypes), whether or not a NodePool references it: its status, at its UID and generation,
// succeeded or failed.
func (f *instanceTypeFeed) unresolved(ref v1.NodeClassReference) string {
	e, ok := nodeclass.Get(f.state.NodeClasses, ref)
	if !ok {
		return ""
	}
	if p, ok := f.provider.(interface{ Holds(string) bool }); ok && p.Holds(ref.Name) {
		return ""
	}
	if r, _ := instancetype.Resolved(f.state.InstanceTypes, ref); r != instancetype.Pending {
		return ""
	}
	st, _ := f.state.InstanceTypes.Statuses.Get(ref)
	return fmt.Sprintf("NodeClass %s (generation %d, resolved generation %d)", ref.Name, e.Object.GetGeneration(), st.Object.Generation)
}
