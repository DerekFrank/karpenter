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

// Package pdb holds the PodDisruptionBudget store, whose budgets decide which pods Karpenter can evict. See
// pkg/cluster/AGENTS.md.
package pdb

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
)

// Derived are the fields derived about a PodDisruptionBudget.
//
// +state:derived:store=PodDisruptionBudget,key=types.NamespacedName,object=*policyv1.PodDisruptionBudget
type Derived struct {
	// Budget is the PDB's selector and what it allows, parsed from its own spec and status once per version of it
	// (budgets), which the PDB limits read on each pass without parsing a selector.
	Budget *Budget
}

// Budget is what a PodDisruptionBudget allows of the pods its selector selects in its namespace.
type Budget struct {
	// Key is the PDB's namespaced name.
	Key types.NamespacedName
	// Selector selects the pods the budget covers, in its namespace, or nil for a PDB whose selector doesn't parse.
	Selector labels.Selector
	// Err is why the PDB's selector doesn't parse, or nil.
	Err error
	// DisruptionsAllowed is the status's number of pods the budget allows to be disrupted now.
	DisruptionsAllowed int32
	// FullyBlocking is whether the budget never allows a pod to be disrupted: maxUnavailable 0 or 0%, or
	// minAvailable 100%.
	FullyBlocking bool
	// AlwaysEvictUnhealthy is whether the budget lets an unhealthy pod be evicted whatever it allows
	// (unhealthyPodEvictionPolicy AlwaysAllow).
	AlwaysEvictUnhealthy bool
}

// Equal compares two budgets by identity: each version of a PDB parses a new one.
func (b *Budget) Equal(o *Budget) bool { return b == o }

// budgets parses each PDB's Budget from its own spec and status onto its own entry, once per version of it.
var budgets = state.DeriveFromSelf(func(_ types.NamespacedName, e Entry) state.Object[*policyv1.PodDisruptionBudget] {
	return state.Object[*policyv1.PodDisruptionBudget]{Object: e.Object}
},
	func(key types.NamespacedName, _ state.Object[*policyv1.PodDisruptionBudget]) types.NamespacedName {
		return key
	},
	func(key types.NamespacedName, t state.Object[*policyv1.PodDisruptionBudget]) state.Value[*Budget] {
		return state.Value[*Budget]{V: BudgetOf(key, t.Object)}
	},
	Fields.Budget)

// BudgetOf parses the PDB's budget.
func BudgetOf(key types.NamespacedName, pdb *policyv1.PodDisruptionBudget) *Budget {
	b := &Budget{
		Key:                key,
		DisruptionsAllowed: pdb.Status.DisruptionsAllowed,
		FullyBlocking: (pdb.Spec.MaxUnavailable != nil && pdb.Spec.MaxUnavailable.Type == intstr.Int && pdb.Spec.MaxUnavailable.IntVal == 0) ||
			(pdb.Spec.MaxUnavailable != nil && pdb.Spec.MaxUnavailable.Type == intstr.String && pdb.Spec.MaxUnavailable.StrVal == "0%") ||
			(pdb.Spec.MinAvailable != nil && pdb.Spec.MinAvailable.Type == intstr.String && pdb.Spec.MinAvailable.StrVal == "100%"),
		AlwaysEvictUnhealthy: pdb.Spec.UnhealthyPodEvictionPolicy != nil && *pdb.Spec.UnhealthyPodEvictionPolicy == policyv1.AlwaysAllow,
	}
	b.Selector, b.Err = metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
	return b
}

// New returns the PodDisruptionBudget store, which follows from, the newest version of each PDB.
//
// The store is the PDBs, by namespaced name: an object store, which derives each one's Budget from its own spec and
// status.
//
//storelint:builder
func New(g *state.Gate, from *overlay.Source) *Store {
	return state.NewObjectStore[types.NamespacedName, *policyv1.PodDisruptionBudget, Derived](from, g, state.WithDerived(budgets))
}
