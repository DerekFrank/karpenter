// Package provisioning holds a controller that builds stores, which only pkg/cluster may, calls a pkg/cluster builder,
// which only a controller's Register may, writes what pkg/cluster shares, and claims a HoldableField's holds.
package provisioning

import (
	"context"

	"github.com/awslabs/operatorpkg/state"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

type Controller struct {
	state       *cluster.State
	kube        client.Writer
	nominations *state.Holds[types.NamespacedName, string, *corev1.Node, nodeclaim.Derived, nodeclaim.Nominations]
}

func NewController(s *cluster.State) *Controller {
	s.DeriveHealth(func(string) bool { return true })                 // want `s.DeriveHealth is a pkg/cluster builder of a store, a DerivedField or an index: call it from a controller's Register`
	_ = state.NewStore[string, *corev1.Node, nodeclaim.Derived]()     // want `state.NewStore builds a store`
	_ = state.LabelIndexOn[string, *corev1.Node, nodeclaim.Derived]() // want `state.LabelIndexOn builds a store`
	_ = s.Healthy()
	return &Controller{state: s}
}

// Register passes the controller's policy to a pkg/cluster builder, which a Register may, builds a store, which it may
// not, and claims the Nominations field's holds.
func (c *Controller) Register(_ context.Context, m manager.Manager) error {
	c.state.DeriveHealth(func(string) bool { return true })
	_ = state.IndexOn(func(string, nodeclaim.Entry) []string { return nil }) // want `state.IndexOn builds a store`
	c.nominations = nodeclaim.Fields.Nominations.Holds(c.state.NodeClaims)
	return m.Add(c.state.NodeClaims) // want `c.state.NodeClaims is a shared store: only cluster.State.RegisterHydrators adds it to the manager`
}

// Reconcile writes cluster state other than through the holds it claims.
func (c *Controller) Reconcile(ctx context.Context) {
	c.state.NodeClaims.Feed("a", nil) // want `c.state.NodeClaims.Feed feeds a store, which is a hydrator's write`
	c.state.Publisher.Publish(nil)    // want `c.state.Publisher.Publish is a hydrator's write`
	_ = cluster.NewPublisher(nil)     // want `cluster.NewPublisher builds Publisher, a hydrator`
	_ = c.state.PublisherOf()         // want `c.state.PublisherOf builds Publisher, a hydrator`
	_ = c.state.Publisher.Published() // want `c.state.Publisher.Published is a hydrator's write`
}

// write writes objects pkg/cluster shares with a store, and copies of them.
func (c *Controller) write(ctx context.Context) {
	for _, e := range c.state.LaunchedNodes() {
		_ = c.kube.Update(ctx, e.Object) // want `e.Object is an object a pkg/cluster value shares with the informer cache`
		_ = c.kube.Update(ctx, e.Object.DeepCopy())
		e.Object.Spec.ProviderID = "a" // want `e.Object.Spec.ProviderID writes through an object a pkg/cluster value shares with a store`
		v := cluster.ViewOfNodeClaim(e)
		v.NodeClaim().Spec.Unschedulable = true // want `v.NodeClaim\(\).Spec.Unschedulable writes through an object a pkg/cluster value shares with a store`
		own := v.NodeClaim().DeepCopy()
		own.Spec.Unschedulable = true
	}
	n := &corev1.Node{}
	n.Spec.Unschedulable = true
	_ = c.kube.Update(ctx, n)
}

// read reads node facts from node entries, which NodeView owns, and a NodeClaim's own fields.
func (c *Controller) read() {
	for _, e := range c.state.LaunchedNodes() {
		_ = e.Object.Labels             // want `e.Object.Labels reads a node fact from a node entry's object`
		_ = e.Object.Spec.Taints        // want `e.Object.Spec.Taints reads a node fact from a node entry's object`
		_ = e.Object.Status.Allocatable // want `e.Object.Status.Allocatable reads a node fact from a node entry's object`
		_ = e.Derived.Linked.Node.Name  // want `e.Derived.Linked.Node.Name reads the Node a NodeClaim entry carries`
		_ = e.Object.Spec.ProviderID
	}
}

// subsets picks a part of the NodeClaim store's entries by a value another package declares.
func (c *Controller) subsets() {
	_ = state.SubsetOf(c.state.NodeClaims.Reader, func(string, nodeclaim.Entry) cluster.Marked { return cluster.Marked{} }) // want `Marked.Equal is hand-written`
	_ = state.SubsetOf(c.state.NodeClaims.Reader, func(string, nodeclaim.Entry) cluster.Inputs { return cluster.Inputs{} })
}

// spelled spells out a state type.
var spelled state.Entry[*corev1.Node, nodeclaim.Derived] // want `spells out state.Entry`
