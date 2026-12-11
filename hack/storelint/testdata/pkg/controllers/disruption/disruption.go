// Package disruption builds the provisioner.
package disruption

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
)

func Claim(s *cluster.State) *provisioning.Controller {
	return provisioning.NewController(s)
}
