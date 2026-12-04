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

// Package controllers holds a controller that builds stores, which only pkg/state and pkg/cluster may, and calls a
// pkg/cluster builder, which only a controller's Register may.
package controllers

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/pool"
	"sigs.k8s.io/karpenter/pkg/state"
)

type Controller struct {
	usage *cluster.NodePoolUsage
	// pools is a kind's store, which a pkg/cluster subpackage builds.
	pools *pool.Store
	local *state.Store[string, string, int, struct{}]
	// wakes is a Derive target read only as a source.
	wakes *state.Store[string, string, int, struct{}]
	// read is a Derive target the controller reads.
	read   *state.Store[string, string, int, struct{}]
	index  *state.Index[string, string, int, struct{}, string]
	claims *state.Earmark[int]
}

func newLocal() *state.Store[string, string, int, struct{}] {
	return state.NewStore[string, string, int, struct{}]() // want `state.NewStore builds a store`
}

func NewController(usage *cluster.NodePoolUsage, pools *pool.Store) *Controller {
	pools.DeriveHealth(func(string) bool { return true }) // want `pools.DeriveHealth builds a store: call it from a controller's Register`
	_ = pool.New()                                        // want `pool.New builds a store: call it from a controller's Register`
	_ = pools.Healthy()
	usage.NodeClaims.Subscribe(func() {})                 // want `Subscribe in a constructor`
	usage.DeriveHealth(func(string) bool { return true }) // want `usage.DeriveHealth builds a store: call it from a controller's Register`
	_ = usage.Healthy()
	return &Controller{
		usage:  usage,
		local:  state.NewStore[string, string, int, struct{}](),                                                     // want `state.NewStore builds a store`
		index:  state.NewIndex(usage.Raw, func(string, state.Entry[string, int, struct{}]) []string { return nil }), // want `state.NewIndex builds a store`
		claims: state.NewEarmark[int](nil),                                                                          // want `state.NewEarmark builds a store`
	}
}

// Register passes the controller's policy to a pkg/cluster builder and subscribes, which a Register may, and builds
// stores, which it may not.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	c.usage.DeriveHealth(func(string) bool { return true })
	c.pools.DeriveHealth(func(string) bool { return true })
	_ = m.Add(c.pools) // want `c.pools is a shared store: only cluster.State.Register adds it to the manager`
	c.usage.NodeClaims.Subscribe(func() {})
	c.wakes = state.NewStore[string, string, int, struct{}]() // want `state.NewStore builds a store`
	c.read = state.NewStore[string, string, int, struct{}]()  // want `state.NewStore builds a store`
	state.Derive(c.usage.NodeClaims, c.wakes)                 // want `state.Derive builds a store` `wakes is read only as a source`
	state.Derive(c.usage.NodeClaims, c.read)                  // want `state.Derive builds a store`
	_ = c.wakes.Source(nil)
	c.local = state.NewStore[string, string, int, struct{}]() // want `state.NewStore builds a store`
	return m.Add(c.local)
}

// Reconcile reads what Register derived.
func (c *Controller) Reconcile() Result {
	_, _ = c.read.Get("a")
	return Result{RequeueAfter: time.Minute} // want `RequeueAfter in a controller that reads stores`
}

// Expire requeues at a deadline, on a line that says so.
func (c *Controller) Expire() Result {
	return Result{RequeueAfter: time.Minute} //storelint:deadline a reservation's TTL
}

// Poll requeues to poll what no store holds, on a line that says so.
func (c *Controller) Poll() Result {
	return Result{RequeueAfter: time.Minute} //storelint:poll an API that may not be installed
}

func (c *Controller) Requeue(r *Result) {
	r.RequeueAfter = time.Second // want `RequeueAfter in a controller that reads stores`
}

// Result stands in for reconcile.Result.
type Result struct{ RequeueAfter time.Duration }

type Other struct{ usage *cluster.NodePoolUsage }

// Register without a context isn't a controller's Register.
func (o Other) Register(manager.Manager) error {
	o.usage.DeriveHealth(nil) // want `o.usage.DeriveHealth builds a store`
	return nil
}

// wire builds the state, which cluster.New may anywhere, and a NodePool usage, which a package-level builder may only
// in a Register.
func wire() {
	_ = cluster.New()
	_ = cluster.NewNodePoolUsage() // want `cluster.NewNodePoolUsage builds a store: call it from a controller's Register`
}

func helper(store *state.Store[string, string, int, struct{}]) {
	_ = state.NewStore[string, int, struct{}, struct{}]()                                               // want `state.NewStore builds a store`
	_ = state.NewIndex(store, func(string, state.Entry[string, int, struct{}]) []string { return nil }) // want `state.NewIndex builds a store`
	_ = state.NewEarmark[int](nil)                                                                      // want `state.NewEarmark builds a store`
}

var _ = state.NewObjectStore[string, string, struct{}, struct{}]() // want `state.NewObjectStore builds a store`

// tested is a Contribution with a law test.
type tested int

func (t tested) Update(f int, prev tested) int { return f + int(t-prev) }

// untested is a Contribution without one.
type untested int // want `untested is a Contribution without a statetest.ExpectContribution test`

func (u untested) Update(f int, prev untested) int { return f + int(u-prev) }

// disrupt writes a copy of the NodeClaim a store holds, never the NodeClaim itself.
func disrupt(ctx context.Context, kubeClient client.Writer, node cluster.NodeView) {
	_ = kubeClient.Delete(ctx, node.NodeClaim())       // want `node.NodeClaim\(\) is the informer cache's object, which a client write overwrites`
	_ = kubeClient.Patch(ctx, (node.NodeClaim()), nil) // want `node.NodeClaim\(\) is the informer cache's object, which a client write overwrites`
	_ = kubeClient.Delete(ctx, node.NodeClaim().DeepCopy())
	_ = node.NodeClaim().StatusConditions() // want `node.NodeClaim\(\) is the informer cache's object, which StatusConditions\(\) writes`
	_ = node.NodeClaim().StatusConditions(true)
	_ = node.NodeClaim().DeepCopy().StatusConditions()
}

// writeEntries writes the objects of entries read without a copy, which are the store's, and of entries read with one,
// which are the caller's.
func writeEntries(ctx context.Context, kubeClient client.Writer, nodeClaims *cluster.NodeClaims, idx *state.Index[string, *cluster.NodeClaim, cluster.NodeClaimDerived, struct{}, string]) {
	copied, _ := nodeClaims.Get("a")
	_ = kubeClient.Patch(ctx, copied.Object, nil)
	shared, _ := nodeClaims.Get("a", client.UnsafeDisableDeepCopy)
	_ = kubeClient.Patch(ctx, shared.Object, nil)          // want `shared.Object is the informer cache's object, which a client write overwrites`
	_ = kubeClient.Delete(ctx, shared.Derived.Linked.Node) // want `shared.Derived.Linked.Node is the informer cache's object, which a client write overwrites`
	_ = kubeClient.Delete(ctx, copied.Derived.Linked.Node) // want `copied.Derived.Linked.Node is the informer cache's object, which a client write overwrites`
	nc := shared.Object
	_ = nc.StatusConditions() // want `nc is the informer cache's object, which StatusConditions\(\) writes`
	_ = nc.DeepCopy().StatusConditions()
	for _, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
		_ = kubeClient.Patch(ctx, e.Object, nil)                               // want `e.Object is the informer cache's object, which a client write overwrites`
		_ = kubeClient.Patch(ctx, cluster.ViewOfNodeClaim(e).NodeClaim(), nil) // want `cluster.ViewOfNodeClaim\(e\).NodeClaim\(\) is the informer cache's object, which a client write overwrites`
	}
	for _, e := range nodeClaims.List() {
		_ = kubeClient.Patch(ctx, e.Object, nil)
	}
	for _, e := range idx.List("x", client.UnsafeDisableDeepCopy) {
		_ = e.Object.StatusConditions() // want `e.Object is the informer cache's object, which StatusConditions\(\) writes`
	}
	for _, e := range idx.List("x") {
		_ = e.Object.StatusConditions()
	}
	for _, e := range cluster.LaunchedNodes() {
		_ = kubeClient.Delete(ctx, e.Object) // want `e.Object is the informer cache's object, which a client write overwrites`
	}
	for _, nodeClaim := range cluster.Unlaunched() {
		_ = kubeClient.Delete(ctx, nodeClaim) // want `nodeClaim is the informer cache's object, which a client write overwrites`
	}
}

// updateIntent Updates an intent from entries read with and without a copy: one read without a copy shares the store's
// Intent.
func updateIntent(nodeClaims *cluster.NodeClaims, deletion *cluster.Deletion, intent *state.Intent[string, *cluster.NodeClaim, cluster.NodeClaimDerived, struct{}, bool]) {
	copied, _ := nodeClaims.Get("a")
	_ = deletion.Update("a", &copied)
	_ = intent.Update("a", &copied)
	shared, _ := nodeClaims.Get("a", client.UnsafeDisableDeepCopy)
	_ = deletion.Update("a", &shared) // want `shared was read without a copy, so its Intent is the store's own`
	_ = intent.Update("a", &(shared)) // want `shared was read without a copy, so its Intent is the store's own`
	for name, e := range nodeClaims.List(client.UnsafeDisableDeepCopy) {
		_ = deletion.Update(name, &e)       // want `e was read without a copy, so its Intent is the store's own` `deletion.Update Updates &e, which it took from a range over a List or an index`
		_ = deletion.UpdateWindow(name, &e) // want `e was read without a copy, so its Intent is the store's own` `deletion.UpdateWindow Updates &e, which it took from a range`
	}
	for name, e := range nodeClaims.List() {
		_ = deletion.Update(name, &e) // want `deletion.Update Updates &e, which it took from a range over a List or an index: Update an entry a Get of name returned in the same function`
	}
}

// fromParameter writes the object of an entry it's passed, which may be a store's own.
func fromParameter(ctx context.Context, kubeClient client.Writer, e cluster.NodeClaimEntry) {
	_ = kubeClient.Delete(ctx, e.Object) // want `e.Object is the informer cache's object, which a client write overwrites`
	_ = kubeClient.Delete(ctx, e.Object.DeepCopy())
}

// listByField matches a field with a store's List, which panics on it.
func listByField(nodeClaims *cluster.NodeClaims, idx *state.Index[string, *cluster.NodeClaim, cluster.NodeClaimDerived, struct{}, string]) {
	for range nodeClaims.List(client.MatchingFields{"status.providerID": "a"}) { // want `client.MatchingFields in a store's List, which panics on it`
	}
	for range idx.List("a", client.UnsafeDisableDeepCopy, client.MatchingFields{"x": "y"}) { // want `client.MatchingFields in a store's List`
	}
	for range nodeClaims.List(client.MatchingLabels{"a": "b"}, client.UnsafeDisableDeepCopy) {
	}
}

// readFacts reads node facts from a node entry, which readers read through the NodeView, and the NodeClaim's own spec
// and status, which they read from the entry.
func readFacts(e cluster.NodeClaimEntry) {
	_ = e.Object.Labels             // want `e.Object.Labels reads a node fact from a node entry's object`
	_ = e.Object.Spec.Taints        // want `e.Object.Spec.Taints reads a node fact`
	_ = e.Object.Status.Capacity    // want `e.Object.Status.Capacity reads a node fact`
	_ = e.Object.Status.Allocatable // want `e.Object.Status.Allocatable reads a node fact`
	_ = e.Derived.Linked.Node.Name  // want `e.Derived.Linked.Node.Name reads the Node a NodeClaim entry carries`
	_ = e.Object.Conditions
	_ = e.Object.Spec.NodeClassRef
	_ = e.Object.Status.ProviderID
	_ = e.Object.DeepCopy()
	_ = cluster.ViewOfNodeClaim(e).NodeClaim()
}
