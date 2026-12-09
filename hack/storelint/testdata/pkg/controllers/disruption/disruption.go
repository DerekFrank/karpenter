// Package disruption imports provisioning, which claims the Nominations field's holds, and claims them again.
package disruption

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
)

func Claim(s *cluster.State) *provisioning.Controller {
	_ = nodeclaim.Fields.Nominations.Holds(s.NodeClaims) // want `sigs.k8s.io/karpenter/pkg/cluster/nodeclaim.Fields.Nominations's Holds is claimed by another package, sigs.k8s.io/karpenter/pkg/controllers/provisioning`
	return provisioning.NewController(s)
}
