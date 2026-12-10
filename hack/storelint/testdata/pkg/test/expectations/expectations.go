// Package expectations is a stand-in for pkg/test's helpers, which build the hydrators a spec drives.
package expectations

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// Publish publishes through a hydrator a helper builds, as a spec's would.
func Publish(s *cluster.State) {
	cluster.NewPublisher(s.NodeClaims).Publish(nil)
	s.PublisherOf().Publish(nil)
}
