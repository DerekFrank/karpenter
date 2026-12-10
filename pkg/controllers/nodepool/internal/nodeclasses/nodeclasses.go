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

// Package nodeclasses reads a NodePool's NodeClass from the NodeClass stores, and wakes the NodePool controllers that
// read it on its changes.
package nodeclasses

import (
	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	clusternodepool "sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/controllers/internal/mapped"
)

// Of returns the NodeClass the NodePool's nodeClassRef names, whether it's of a kind the provider supports, and whether
// the stores hold it. The NodeClass is the store's own: never change it.
func Of(nodeClasses *nodeclass.Stores, nodePool *v1.NodePool) (nc status.Object, supported bool, found bool) {
	ref := lo.FromPtr(nodePool.Spec.Template.Spec.NodeClassRef)
	if _, _, ok := nodeClasses.Kind(ref); !ok {
		return nil, false, false
	}
	e, ok := nodeclass.Get(nodeClasses, ref, client.UnsafeDisableDeepCopy)
	if !ok || e.Object == nil {
		return nil, true, false
	}
	return e.Object, true, true
}

// Source wakes each NodePool whose NodeClass, of any kind, appears, goes, or whose on changes: the NodeClass stores
// narrowed to on, each NodeClass's request mapped to the NodePools in nodePools whose nodeClassRef names a NodeClass of
// its name, of a kind the provider supports, through the NodePools' index of it (clusternodepool.ByNodeClass). The
// stores hold the NodeClass by the time it wakes a NodePool, so a NodePool's reconcile reads it.
func Source[T state.Equaler[T]](nodeClasses *nodeclass.Stores, nodePools clusternodepool.Reader, on func(v1.NodeClassReference, nodeclass.Entry) T) source.SyncingSource {
	return mapped.Source(nodeclass.NamedSource(nodeClasses, on), func(r reconcile.Request) []reconcile.Request {
		var reqs []reconcile.Request
		for _, k := range nodeClasses.Kinds() {
			for name := range clusternodepool.ByNodeClass.List(nodePools, k.Ref(r.Name), client.UnsafeDisableDeepCopy) {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
			}
		}
		return reqs
	})
}
