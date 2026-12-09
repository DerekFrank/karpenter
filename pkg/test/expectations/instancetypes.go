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

// publishTimeout bounds a provider setter's wait for the feed to publish its change, as a write's sync timeout bounds a
// write's.
const publishTimeout = 30 * time.Second

// instanceTypeFeed is the production instance type feed (instancetype.Controller) that
// NewClusterState runs against a spec's cluster state, as the manager runs it: a controller-runtime controller,
// unmanaged, woken by the controller's own Sources (the NodeClass stores and the provider's InstanceTypeChanges). It's
// also the env.Client Awaiter that makes a write of a NodeClass return once it's published, and the provider's await
// that makes a setter return once its change is.
type instanceTypeFeed struct {
	// ctx is the spec's, which a setter's wait is bounded by.
	ctx        context.Context
	state      karpentercluster.State
	provider   cloudprovider.CloudProvider
	controller *instancetype.Controller

	// started counts the reconciles started, each numbered by the count when it starts, and returned those that
	// returned.
	started  atomic.Uint64
	returned atomic.Uint64
	mu       sync.Mutex
	// settled are, by NodeClass name, the number of the latest reconcile that returned without an error or a requeue.
	settled map[string]uint64
}

// PublishInstanceTypes publishes the instance types cloudProvider reports for the NodeClasses named name into s, as one
// reconcile of the instance type feed does, for a benchmark or a spec that runs no feed: only a hydrator writes cluster
// state's instance types. The feed it reconciles claims the NodeClasses' feed status, so s runs no other feed, and it's
// called once per s.
func PublishInstanceTypes(ctx context.Context, s karpentercluster.State, cloudProvider cloudprovider.CloudProvider, name string) error {
	feed := instancetype.NewController(cloudProvider, s.NodeClasses, s.InstanceTypes)
	feed.Claim()
	_, err := feed.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	return err
}

// startInstanceTypeFeed runs the instance type feed of s until the func it returns is called, which returns once no
// reconcile runs and none will, and may be called more than once.
func startInstanceTypeFeed(ctx context.Context, env *test.Environment, cloudProvider cloudprovider.CloudProvider, s karpentercluster.State) (*instanceTypeFeed, func()) {
	GinkgoHelper()
	f := &instanceTypeFeed{
		ctx:        ctx,
		state:      s,
		provider:   cloudProvider,
		controller: instancetype.NewController(cloudProvider, s.NodeClasses, s.InstanceTypes),
		settled:    map[string]uint64{},
	}
	// Register claims the NodeClasses' feed status, and builds the publisher, on a manager that never starts: the feed
	// runs as the unmanaged controller below.
	ExpectRegistered(ctx, env, f.controller)
	c, err := controller.NewTypedUnmanaged[reconcile.Request](f.controller.Name(), controller.TypedOptions[reconcile.Request]{
		Reconciler:              f,
		RateLimiter:             reasonable.RateLimiter(),
		MaxConcurrentReconciles: 10,
		// Each spec runs its own.
		SkipNameValidation: lo.ToPtr(true),
	})
	Expect(err).ToNot(HaveOccurred())
	for _, src := range f.controller.Sources() {
		Expect(c.Watch(src)).To(Succeed())
	}
	removeAwaiter := env.Client.(*test.SyncingClient).AddAwaiter(f)
	unregister := func() {}
	if p, ok := cloudProvider.(interface {
		AwaitInstanceTypeChanges(func(string) func()) func()
	}); ok {
		unregister = p.AwaitInstanceTypeChanges(f.awaitChange)
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := c.Start(ctx); err != nil {
			fmt.Fprintf(GinkgoWriter, "the instance type feed stopped, %s\n", err)
		}
	}()
	var once sync.Once
	return f, func() {
		once.Do(func() {
			removeAwaiter()
			unregister()
			cancel()
			<-done
		})
	}
}

// Reconcile reconciles the feed, numbering the reconcile, and records it as the NodeClass's latest settled one once it
// returns without an error or a requeue.
func (f *instanceTypeFeed) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	n := f.started.Add(1)
	defer f.returned.Add(1)
	result, err := f.controller.Reconcile(ctx, req)
	if err == nil && !result.Requeue { //nolint:staticcheck // the feed requeues with backoff
		f.mu.Lock()
		f.settled[req.Name] = max(f.settled[req.Name], n)
		f.mu.Unlock()
	}
	return result, err
}

// AwaitWrite returns once a NodeClass written is published, if there's something to wait for (see unpublished). A
// write of anything else, a NodePool included, returns at once: whether a NodeClass is published doesn't depend on
// the NodePools that reference it.
func (f *instanceTypeFeed) AwaitWrite(ctx context.Context, obj client.Object) error {
	gk := object.GVK(obj).GroupKind()
	if !lo.ContainsBy(f.provider.GetSupportedNodeClasses(), func(nc status.Object) bool { return object.GVK(nc).GroupKind() == gk }) {
		return nil
	}
	return f.await(ctx, []v1.NodeClassReference{{Group: gk.Group, Kind: gk.Kind, Name: obj.GetName()}}, 0)
}

// awaitPublished returns once each NodeClass the stores hold is published, if there's something to wait for: a State
// built over NodePools and NodeClasses the API server already holds is returned once they are.
func (f *instanceTypeFeed) awaitPublished(ctx context.Context) {
	GinkgoHelper()
	var refs []v1.NodeClassReference
	for ref := range nodeclass.List(f.state.NodeClasses) {
		refs = append(refs, ref)
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	Expect(f.await(ctx, refs, 0)).To(Succeed())
}

// awaitChange is the provider's await of a setter's change of the NodeClass named name, or of every NodeClass for "":
// it's called once the change is made and before it's emitted, so that each reconcile numbered after the count it
// reads reads the change, and the func it returns once the change is emitted, which returns once each NodeClass it
// affects is published by such a reconcile, if there's something to wait for.
func (f *instanceTypeFeed) awaitChange(name string) func() {
	after := f.started.Load()
	return func() {
		GinkgoHelper()
		var refs []v1.NodeClassReference
		if name == "" {
			for ref := range nodeclass.List(f.state.NodeClasses) {
				refs = append(refs, ref)
			}
		} else {
			refs = nodeclass.Refs(f.state.NodeClasses, name)
		}
		ctx, cancel := context.WithTimeout(f.ctx, publishTimeout)
		defer cancel()
		Expect(f.await(ctx, refs, after)).To(Succeed())
	}
}

// await polls until no NodeClass of refs is unpublished, or fails once ctx is done, naming each that is.
func (f *instanceTypeFeed) await(ctx context.Context, refs []v1.NodeClassReference, after uint64) error {
	for interval := time.Millisecond; ; interval = min(interval*3/2, 20*time.Millisecond) {
		var waiting []string
		for _, ref := range refs {
			if w := f.unpublished(ref, after); w != "" {
				waiting = append(waiting, w)
			}
		}
		if len(waiting) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the instance type feed to publish %s, %w", strings.Join(waiting, "; "), ctx.Err())
		case <-time.After(interval):
		}
	}
}

// unpublished describes what a writer waits for of the NodeClass ref names, or returns "" when there's nothing to wait
// for. There's something to wait for only when the stores hold the NodeClass and the provider reports a set for its
// generation, not held, with no error and no observed generation behind it, whether or not a NodePool references it:
// its publish, Published at its generation by a reconcile that started after after.
func (f *instanceTypeFeed) unpublished(ref v1.NodeClassReference, after uint64) string {
	e, ok := nodeclass.Get(f.state.NodeClasses, ref)
	if !ok {
		return ""
	}
	generation, published := e.Object.GetGeneration(), nodeclass.ProgressOf(e).Published
	if p, ok := f.provider.(interface{ Reports(string, int64) bool }); ok && !p.Reports(ref.Name, generation) {
		return ""
	}
	f.mu.Lock()
	settled := f.settled[ref.Name] > after
	f.mu.Unlock()
	if published == generation && settled {
		return ""
	}
	return fmt.Sprintf("NodeClass %s (generation %d, Published %d)", ref.Name, generation, published)
}
