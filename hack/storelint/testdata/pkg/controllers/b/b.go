// Package b claims the Usage field's holds, as package a does, which no package but pkg/controllers imports both of.
package b

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
)

func Claim(s *cluster.State) {
	_ = nodeclaim.Fields.Usage.Holds(s.NodeClaims)
}
