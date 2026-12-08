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

The package fact is reported at the start of the package's first file. // want package:"intentHandles"
*/

// Package cluster is a stand-in for pkg/cluster: it builds the shared stores, and only its State.Register adds them to
// the manager.
package cluster

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/karpenter/pkg/apis"
	"sigs.k8s.io/karpenter/pkg/state"
)

// Fields are a store's Derived fields: each collection says what bounds it.
type Fields struct {
	Names map[string]int // bounded: names per pool
	Pods  []string       // want `Fields.Pods is a collection in a store's fields`
	Usage Usage
}

// Usage is nested in Fields, so its collections are a store's fields too.
type Usage struct {
	// bounded: resources
	Resources map[string]int
	Ports     []int // want `Usage.Ports is a collection in a store's fields`
}

// Unrelated is no store's fields.
type Unrelated struct{ Pods []string }

type NodePoolUsage struct {
	NodeClaims state.Reader[string, string, Fields, struct{}]
	store      *state.Store[string, string, Fields, struct{}]
	Raw        *state.Store[string, string, int, struct{}] // want `NodePoolUsage.Raw exports a raw store`
}

// Store returns the raw store.
func (u *NodePoolUsage) Store() *state.Store[string, string, Fields, struct{}] { return u.store } // want `Store returns a raw store`

// DeriveHealth is a builder: it builds a Derive by a controller's policy, through a function of the package, so it
// carries the builds fact.
func (u *NodePoolUsage) DeriveHealth(unhealthy func(string) bool) { u.deriveHealth(unhealthy) } // want DeriveHealth:"builds"

func (u *NodePoolUsage) deriveHealth(unhealthy func(string) bool) { // want deriveHealth:"builds"
	state.Derive(u.NodeClaims, u.store, unhealthy)
}

// Healthy reads the store, and builds nothing.
func (u *NodePoolUsage) Healthy() bool {
	_, ok := u.NodeClaims.Get("a")
	return ok
}

// NewNodePoolUsage is a builder that isn't a method: it builds a store, so it carries the builds fact too.
func NewNodePoolUsage() *NodePoolUsage { // want NewNodePoolUsage:"builds"
	store := state.NewStore[string, string, Fields, struct{}]()
	return &NodePoolUsage{NodeClaims: store.Reader, store: store}
}

type State struct {
	NodePoolUsage *NodePoolUsage
}

// New builds the state every controller is given, where the operator is wired, so it carries no builds fact.
// Option configures New.
type Option func()

// WithSources reads each kind from sources rather than the overlay client's.
func WithSources(sources any) Option { return func() {} }

func New(opts ...Option) State {
	nodeClaims := state.NewStore[string, string, Fields, struct{}]()
	d := state.Derive(nodeClaims.Reader, state.NewStore[string, string, bool, struct{}]())
	d.Remove()
	nodeClaims.Subscribe(func() {})
	return State{NodePoolUsage: &NodePoolUsage{NodeClaims: nodeClaims.Reader, store: nodeClaims}}
}

func (s State) Register(m manager.Manager) error {
	return m.Add(s.NodePoolUsage.store)
}

func (s State) Start(m manager.Manager) error {
	return m.Add(s.NodePoolUsage.store) // want `s.NodePoolUsage.store is a shared store: only cluster.State.Register adds it to the manager`
}

type NodeClaim struct {
	Conditions []string
	Labels     map[string]string
	Spec       NodeClaimSpec
	Status     NodeClaimStatus
}

type NodeClaimSpec struct {
	Taints       []string
	NodeClassRef string
}

type NodeClaimStatus struct {
	Capacity    map[string]int
	Allocatable map[string]int
	ProviderID  string
}

func (n *NodeClaim) DeepCopy() *NodeClaim {
	return &NodeClaim{Conditions: append([]string(nil), n.Conditions...)}
}

func (n *NodeClaim) StatusConditions(observedOnly ...bool) []string { return n.Conditions }

type Node struct{ Name string }

func (n *Node) DeepCopy() *Node { return &Node{Name: n.Name} }

// NodeClaimDerived carries the Node a store holds, through its link.
type NodeClaimDerived struct{ Linked LinkedNode }

// LinkedNode is the Node a NodeClaim links.
type LinkedNode struct{ Node *Node }

type NodeClaimEntry = state.Entry[*NodeClaim, NodeClaimDerived, struct{}]

// NodeClaims are the NodeClaim store's Reader.
type NodeClaims struct {
	state.Reader[string, *NodeClaim, NodeClaimDerived, struct{}]
}

// NodeView shares the objects of the entry it views.
type NodeView struct{ nodeClaim *NodeClaim }

func ViewOfNodeClaim(e NodeClaimEntry) NodeView { return NodeView{nodeClaim: e.Object} }

func (v NodeView) NodeClaim() *NodeClaim { return v.nodeClaim }

// Deletion is an intent handle pkg/cluster wraps, whose Update takes an entry as a state.Intent's does.
type Deletion struct {
	intent *state.Intent[string, *NodeClaim, NodeClaimDerived, struct{}, bool]
}

// Deletion's intent is never built, so it holds no handle, and its Updates are of the entries their callers pass.
func (d *Deletion) Update(name string, e *NodeClaimEntry) error { return d.intent.Update(name, e) } // want Update:"updatesEntry"

func (d *Deletion) UpdateWindow(name string, e *NodeClaimEntry) error { // want UpdateWindow:"updatesEntry"
	return d.intent.Update(name, e)
}

// LaunchedNodes returns entries a store holds, uncopied.
func LaunchedNodes() []NodeClaimEntry { return nil }

// Unlaunched returns objects a store holds, uncopied.
func Unlaunched() []*NodeClaim { return nil }

// Counts are a store's Derived fields that one Derive wrote whole.
type Counts struct {
	Active int
	Usage  Usage
}

// usageField returns the address of one field.
func usageField(c *Counts) *Usage { return &c.Usage }

// wholeField returns its parameter, the whole Derived.
func wholeField(c *Counts) *Counts { return c }

// deriveFields derives one field per Derive, and reports each field func that returns its parameter.
func deriveFields(nodeClaims *state.Store[string, string, Fields, struct{}]) { // want deriveFields:"builds"
	counts := state.NewStore[string, struct{}, Counts, struct{}]()
	key := func(string, state.Entry[string, Fields, struct{}]) string { return "" }
	state.Derive(nodeClaims.Reader, counts, key, nil, func(c *Counts) *int { return &c.Active })
	state.Derive(nodeClaims.Reader, counts, key, nil, func(c *Counts) *map[string]int { return &c.Usage.Resources })
	state.Derive(nodeClaims.Reader, counts, key, nil, usageField)
	state.Derive(nodeClaims.Reader, counts, key, nil, func(c *Counts) *Counts { return c }) // want `the field func of state.Derive returns its parameter, the whole Derived`
	state.Derive(nodeClaims.Reader, counts, key, nil, wholeField)                           // want `the field func of state.Derive returns its parameter, the whole Derived`
	whole := func(c *Counts) *Counts { return c }
	state.Derive(nodeClaims.Reader, counts, key, nil, whole) // want `the field func of state.Derive returns its parameter, the whole Derived`
}

// deriveImpure derives from the source entry alone, and reports each key or value that reads a store.
func deriveImpure(nodeClaims *state.Store[string, string, Fields, struct{}], other *state.Store[string, int, struct{}, struct{}]) { // want deriveImpure:"builds"
	counts := state.NewStore[string, struct{}, Counts, struct{}]()
	key := func(string, state.Entry[string, Fields, struct{}]) string { return "" }
	state.Derive(nodeClaims.Reader, counts, key, func(_ string, e state.Entry[string, Fields, struct{}]) int { return len(e.Object) }, usageField)
	state.Derive(nodeClaims.Reader, counts, key, func(k string, _ state.Entry[string, Fields, struct{}]) int {
		e, _ := other.Get(k) // want `a key or value of state.Derive reads a store through other.Get`
		return e.Object
	}, usageField)
	state.Derive(nodeClaims.Reader, counts, func(string, state.Entry[string, Fields, struct{}]) string {
		for k := range other.List() { // want `a key or value of state.Derive reads a store through other.List`
			return k
		}
		return ""
	}, nil, usageField)
}

// FleetIntent is the intent on a Fleet's entry, whose maps are the store's own in an entry read without a copy.
type FleetIntent struct {
	Pods state.Intended[map[string]bool]
	Size state.Intended[int]
}

type FleetEntry = state.Entry[*apis.Fleet, struct{}, FleetIntent]

// Fleets are the fleet store's Reader.
type Fleets struct {
	state.Reader[string, *apis.Fleet, struct{}, FleetIntent]
}

// FleetOptions is a value pkg/cluster declares, which its callers build and no store holds.
type FleetOptions struct {
	Name  string
	Fleet *apis.Fleet
	Limit map[string]int
}

// own writes its own values' fields, which in pkg/cluster are no store's, and an object a read returned uncopied.
func own(o *FleetOptions, pools *Fleets) {
	o.Limit["a"] = 1
	o.Fleet.Labels["a"] = "b"
	e, _ := pools.Get("a", client.UnsafeDisableDeepCopy)
	e.Object.Labels["a"] = "b" // want `e.Object.Labels\["a"\] writes through an object a store holds`
}
