// Package cluster is a stand-in for pkg/cluster: it builds the shared stores, behind builders, adds them to the manager
// only in State's RegisterHydrators, and reads without writing.
package cluster

import (
	"context"

	"github.com/awslabs/operatorpkg/controller"
	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/events"
)

// State holds a raw store per kind.
type State struct {
	NodeClaims *state.Store[string, *corev1.Node, nodeclaim.Derived, nodeclaim.Notes]
	Publisher  *Publisher
	gate       *state.Gate
	reader     client.Reader
	source     *overlay.Source
	kube       client.Client    // want `client.Client can write the API server`
	writer     client.Writer    // want `client.Writer can write the API server`
	overlay    *overlay.Client  // want `\*overlay.Client can write the API server`
	recorder   events.Recorder  // want `events.Recorder can write the API server`
	nodes      nodeclaim.Reader // the kind's alias
}

// New builds the state every controller is given, where the operator is wired, so it carries no builds fact.
//
//statelint:wiring
func New(source *overlay.Source) *State {
	return &State{NodeClaims: state.NewObjectStore[string, *corev1.Node, nodeclaim.Derived, nodeclaim.Notes](source, state.NewGate()), source: source}
}

// DeriveHealth is a builder: it builds an index by a controller's policy, through a function of the package, and is
// marked, so it carries the builds fact.
//
//statelint:builder
func (s *State) DeriveHealth(unhealthy func(string) bool) { s.deriveHealth(unhealthy) } // want DeriveHealth:"builds"

func (s *State) deriveHealth(func(string) bool) {
	_ = state.IndexOn(func(string, nodeclaim.Entry) []string { return nil })
}

// DeriveUnmarked builds an index, and isn't marked.
func (s *State) DeriveUnmarked() { // want `DeriveUnmarked builds a store, a Deriver or an index: mark it //statelint:builder`
	_ = state.IndexOn(func(string, nodeclaim.Entry) []string { return nil })
}

// Healthy reads the store, and builds nothing.
func (s *State) Healthy() bool {
	_, ok := s.NodeClaims.Get("a")
	return ok
}

// RegisterControllers is the one entry point a controller is registered through, the gate's.
func (s *State) RegisterControllers(ctx context.Context, m manager.Manager, cs ...controller.Controller) error {
	return s.gate.Register(ctx, m, cs...)
}

// Start adds a store to the manager itself, which the gate does.
func (s *State) Start(m manager.Manager) error {
	return m.Add(s.NodeClaims) // want `s.NodeClaims is a store: a Gate's RegisterHydrators adds it to the manager`
}

// Write writes the API server, which pkg/cluster never does.
func (s *State) Write(ctx context.Context, node *corev1.Node) {
	_ = s.kube.Create(ctx, node)                                        // want `s.kube.Create writes the API server`
	_ = s.kube.Status().Update(ctx, node)                               // want `s.kube.Status\(\).Update writes the API server`
	_ = s.kube.DeleteAllOf(ctx, node)                                   // want `s.kube.DeleteAllOf writes the API server`
	_ = s.kube.SubResource("eviction").Create(ctx, node, &corev1.Pod{}) // want `s.kube.SubResource\("eviction"\).Create writes the API server`
	_ = s.writer.Patch(ctx, node, client.MergeFrom(node))               // want `s.writer.Patch writes the API server`
	_ = s.overlay.Delete(ctx, node)                                     // want `s.overlay.Delete writes the API server`
	_ = s.reader.Get(ctx, client.ObjectKeyFromObject(node), node)
	s.recorder.Publish(events.Event{InvolvedObject: node}) // want `s.recorder.Publish writes the API server`
	_ = events.Event{InvolvedObject: node}                 // an event decided on, for a controller to publish
}

// Take takes a client that can write, and one that can't.
func Take(c client.Client, r client.Reader) {} // want `client.Client can write the API server`

// LaunchedNodes returns entries a store holds, uncopied.
func (s *State) LaunchedNodes() []nodeclaim.Entry { return nil }

// NodeView shares the objects of the entry it views.
type NodeView struct{ nodeClaim *corev1.Node }

func ViewOfNodeClaim(e nodeclaim.Entry) NodeView { return NodeView{nodeClaim: e.Object} }

func (v NodeView) NodeClaim() *corev1.Node { return v.nodeClaim }

// own writes its own values' fields, which in pkg/cluster are no store's, and an object a pkg/cluster function
// returned.
func (s *State) own(v *NodeView) {
	v.nodeClaim.Labels["a"] = "b"
	for _, e := range s.LaunchedNodes() {
		e.Object.Labels["a"] = "b" // want `e.Object.Labels\["a"\] writes through an object a store holds`
	}
}

// Publisher publishes instance types into cluster state from outside the informers.
//
//storelint:hydrator
type Publisher struct { // want Publisher:"hydrator"
	store *state.Store[string, *corev1.Node, nodeclaim.Derived, nodeclaim.Notes]
}

// NewPublisher is the Publisher's constructor, which only pkg/cluster and pkg/test's helpers call.
func NewPublisher(store *state.Store[string, *corev1.Node, nodeclaim.Derived, nodeclaim.Notes]) *Publisher {
	return &Publisher{store: store}
}

// PublisherOf is a method that constructs a Publisher, which only pkg/cluster and pkg/test's helpers call.
func (s *State) PublisherOf() *Publisher { return NewPublisher(s.NodeClaims) }

// Publish feeds the store.
func (p *Publisher) Publish(node *corev1.Node) { p.store.Feed("a", node) }

// Published reads the store.
func (p *Publisher) Published() bool { return p.store.Synced() }

// Inputs is a SubsetOf's value, whose Equal state-gen writes.
//
// +state:equal
type Inputs struct { // want Inputs:"equal"
	Ready bool
	Names []string
}

// Raw is a SubsetOf's value without +state:equal.
type Raw struct{ Names []string }

func (r Raw) Equal(o Raw) bool { return len(r.Names) == len(o.Names) }

// Marked is +state:equal, but its Equal is hand-written.
//
// +state:equal
type Marked struct{ Names []string } // want Marked:"equal"

func (m Marked) Equal(o Marked) bool { return len(m.Names) == len(o.Names) } // want `Marked.Equal is hand-written`

// subsets picks parts of the NodeClaim store's entries.
func (s *State) subsets() {
	_ = state.SubsetOf(s.NodeClaims.Reader, func(string, nodeclaim.Entry) Inputs { return Inputs{} })
	_ = state.SubsetOf(s.NodeClaims.Reader, func(string, nodeclaim.Entry) Raw { return Raw{} }) // want `state.SubsetOf's value Raw isn't a \+state:equal type`
	_ = state.SubsetOf(s.NodeClaims.Reader, func(string, nodeclaim.Entry) Marked { return Marked{} })
	_ = state.ObjectSubset(s.NodeClaims.Reader)
}
