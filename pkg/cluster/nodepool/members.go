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

package nodepool

import (
	"cmp"
	"slices"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

// LaunchedNodes returns the entries of the NodePool's launched NodeClaims in nodeClaims, sorted by providerID, read from the
// NodeClaims' index by NodePool rather than a scan of every node. Their objects are the store's, so they must not be
// modified.
func LaunchedNodes(nodeClaims nodeclaim.Reader, nodePoolName string) []nodeclaim.Entry {
	var nodes []nodeclaim.Entry
	for _, e := range nodeclaim.ByNodePool.List(nodeClaims, nodePoolName, client.UnsafeDisableDeepCopy) {
		// An entry that changed since the index read its keys may have left the NodePool.
		if nodeclaim.Launched(e) && e.Object.Labels[v1.NodePoolLabelKey] == nodePoolName {
			nodes = append(nodes, e)
		}
	}
	slices.SortFunc(nodes, func(a, b nodeclaim.Entry) int {
		return cmp.Compare(nodeclaim.LinkedViewOfNodeClaim(a).ProviderID(), nodeclaim.LinkedViewOfNodeClaim(b).ProviderID())
	})
	return nodes
}

// UnlaunchedNodeClaims returns the NodePool's NodeClaims in nodeClaims that have neither a providerID nor a deletionTimestamp, sorted
// by name, read from the NodeClaims' index by NodePool. They are shared with cluster state, so they must not be
// modified.
func UnlaunchedNodeClaims(nodeClaims nodeclaim.Reader, nodePoolName string) []*v1.NodeClaim {
	unlaunchedNodeClaims := state.Objects(state.Where(nodeclaim.ByNodePool.List(nodeClaims, nodePoolName, client.UnsafeDisableDeepCopy), func(e nodeclaim.Entry) bool {
		return unlaunched(e) && e.Object.Labels[v1.NodePoolLabelKey] == nodePoolName
	}))
	slices.SortFunc(unlaunchedNodeClaims, func(a, b *v1.NodeClaim) int { return cmp.Compare(a.Name, b.Name) })
	return unlaunchedNodeClaims
}

func unlaunched(e nodeclaim.Entry) bool {
	return e.Object != nil && e.Object.Status.ProviderID == "" && e.Object.DeletionTimestamp.IsZero()
}
