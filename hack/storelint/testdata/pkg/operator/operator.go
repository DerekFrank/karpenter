// Package operator is a stand-in for pkg/operator, which wires the hydrators.
package operator

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// Publisher builds a hydrator outside pkg/cluster and pkg/test, which only cluster.State.RegisterHydrators may.
func Publisher(s *cluster.State) *cluster.Publisher {
	return s.PublisherOf() // want `s.PublisherOf builds Publisher, a hydrator`
}
