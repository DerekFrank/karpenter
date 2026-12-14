package provisioning

import (
	"context"
	"testing"

	"github.com/awslabs/operatorpkg/state"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

// TestController builds stores, writers and calls builders, and registers controllers, which a test may, and feeds a
// store, which a controller's test may not either.
func TestController(t *testing.T) {
	var m manager.Manager
	s := cluster.New(nil)
	s.DeriveHealth(nil)
	store := state.NewStore[string, *corev1.Node, nodeclaim.Derived, nodeclaim.Notes]()
	_ = NewController(s).Register(context.Background(), m)
	_ = state.IssuerOf(nodeclaim.Fields.Usage)
	store.Feed("a", nil) // want `store.Feed feeds a store, which is a hydrator's write`
	// A spec may build a hydrator, to drive it.
	_ = cluster.NewPublisher(store)
}
