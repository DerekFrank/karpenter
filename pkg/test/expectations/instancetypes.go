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
	"sigs.k8s.io/karpenter/pkg/controllers/nodeclass/instancetypes"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/test"
)

// publishTimeout bounds a provider setter's wait for the feed to publish its change, as a write's sync timeout bounds a
// write's.
const publishTimeout = 30 * time.Second

// instanceTypeFeed is the production instance type feed (pkg/controllers/nodeclass/instancetypes) that
// NewClusterState runs against a spec's cluster state, as the manager runs it: a controller-runtime controller,
// unmanaged, woken by the controller's own Sources (the NodeClass and NodePool stores and the provider's
// InstanceTypeChanges). It's also the env.Client Awaiter that makes a write of a NodePool or a NodeClass return once
// the NodeClass is published, and the provider's await that makes a setter return once its change is.
type instanceTypeFeed struct {
	state      karpentercluster.State
	provider   cloudprovider.CloudProvider
	controller *instancetypes.Controller

	// started counts the reconciles started, each numbered by the count when it starts.
	started atomic.Uint64
	mu      sync.Mutex
	// settled are, by NodeClass name, the number of the latest reconcile that returned without an error or a requeue.
	settled map[string]uint64
}

// startInstanceTypeFeed runs the instance type feed of s until the func it returns, which returns once no reconcile
// runs and none will.
func startInstanceTypeFeed(ctx context.Context, env *test.Environment, cloudProvider cloudprovider.CloudProvider, s karpentercluster.State) (*instanceTypeFeed, func()) {
	GinkgoHelper()
	f := &instanceTypeFeed{
		state:      s,
		provider:   cloudProvider,
		controller: instancetypes.NewController(cloudProvider, s.NodeClasses, s.NodePoolState, s.InstanceTypePublisher),
		settled:    map[string]uint64{},
	}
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
	return f, func() {
		removeAwaiter()
		unregister()
		cancel()
		<-done
	}
}

// Reconcile reconciles the feed, numbering the reconcile, and records it as the NodeClass's latest settled one once it
// returns without an error or a requeue.
func (f *instanceTypeFeed) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	n := f.started.Add(1)
	result, err := f.controller.Reconcile(ctx, req)
	if err == nil && !result.Requeue { //nolint:staticcheck // the feed requeues with backoff
		f.mu.Lock()
		f.settled[req.Name] = max(f.settled[req.Name], n)
		f.mu.Unlock()
	}
	return result, err
}

// AwaitWrite returns once the NodeClass a NodePool written or removed references, or a NodeClass written, is published,
// if there's something to wait for (see unpublished).
func (f *instanceTypeFeed) AwaitWrite(ctx context.Context, obj client.Object) error {
	var refs []v1.NodeClassReference
	if nodePool, ok := obj.(*v1.NodePool); ok {
		if ref := nodePool.Spec.Template.Spec.NodeClassRef; ref != nil {
			refs = append(refs, *ref)
		}
	} else if gk := object.GVK(obj).GroupKind(); lo.ContainsBy(f.provider.GetSupportedNodeClasses(), func(nc status.Object) bool {
		return object.GVK(nc).GroupKind() == gk
	}) {
		refs = append(refs, v1.NodeClassReference{Group: gk.Group, Kind: gk.Kind, Name: obj.GetName()})
	}
	return f.await(ctx, refs, 0)
}

// awaitPublished returns once each NodeClass the stores hold is published, if there's something to wait for: a State
// built over NodePools and NodeClasses the API server already holds is returned once they are.
func (f *instanceTypeFeed) awaitPublished(ctx context.Context) {
	GinkgoHelper()
	var refs []v1.NodeClassReference
	for ref := range f.state.NodeClasses.List() {
		refs = append(refs, ref)
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	Expect(f.await(ctx, refs, 0)).To(Succeed())
}

// awaitChange is the provider's await of a setter's change of the NodeClass named name, or of every NodeClass for "":
// it's called before the change, and the func it returns once the change is emitted, which returns once each NodeClass
// it affects is published by a reconcile that started after the change, if there's something to wait for.
func (f *instanceTypeFeed) awaitChange(name string) func() {
	after := f.started.Load()
	return func() {
		GinkgoHelper()
		var refs []v1.NodeClassReference
		if name == "" {
			for ref := range f.state.NodeClasses.List() {
				refs = append(refs, ref)
			}
		} else {
			refs = f.state.NodeClasses.Refs(name)
		}
		ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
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
// for. There's something to wait for only when the stores hold the NodeClass, and then
//   - while a NodePool references it and the provider reports a set for its generation, not held, with no error and no
//     observed generation behind it: its publish, Published at its generation by a reconcile that started after after;
//   - while none does: the drop of its published generation.
func (f *instanceTypeFeed) unpublished(ref v1.NodeClassReference, after uint64) string {
	e, ok := f.state.NodeClasses.Get(ref)
	if !ok {
		return ""
	}
	generation, published := e.Object.GetGeneration(), e.Intent.Published.Value
	if !f.referenced(ref) {
		if published == 0 {
			return ""
		}
		return fmt.Sprintf("the drop of NodeClass %s, which no NodePool references (generation %d, Published %d)", ref.Name, generation, published)
	}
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

// referenced returns whether a NodePool the stores hold references the NodeClass.
func (f *instanceTypeFeed) referenced(ref v1.NodeClassReference) bool {
	for _, e := range f.state.NodePoolState.List(client.UnsafeDisableDeepCopy) {
		if r := e.Object.Spec.Template.Spec.NodeClassRef; r != nil && *r == ref {
			return true
		}
	}
	return false
}

// instanceType returns the instance type named name of the NodeClass ref names, as an env-run feed of c's environment
// published it, whether one did, and whether c's environment runs a feed.
func instanceType(c client.Client, ref v1.NodeClassReference, name string) (*cloudprovider.InstanceType, bool, bool) {
	sc, ok := c.(*test.SyncingClient)
	if !ok {
		return nil, false, false
	}
	feeds := false
	for _, a := range sc.Awaiters() {
		if f, ok := a.(*instanceTypeFeed); ok {
			feeds = true
			if it, ok := f.state.InstanceTypes.InstanceType(ref, name); ok {
				return it, true, true
			}
		}
	}
	return nil, false, feeds
}

// stopping is a NodePool Source that stops the instance type feed once the NodePool store stops following it, which
// State.Close does: Close returns once no reconcile of the feed runs and none will.
type stopping struct {
	state.Newest
	stop func()
}

func (s stopping) Subscribe(fn func(types.NamespacedName)) func() {
	unsubscribe := s.Newest.Subscribe(fn)
	return func() {
		unsubscribe()
		s.stop()
	}
}
