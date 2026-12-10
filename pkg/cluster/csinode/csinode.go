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

// Package csinode holds the CSINode store, whose drivers count on their Nodes' usage. See pkg/cluster/AGENTS.md.
package csinode

import (
	storagev1 "k8s.io/api/storage/v1"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
)

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

// Derived are the fields derived about a CSINode: none.
//
// +state:derived:store=CSINode,key=string,object=*storagev1.CSINode
type Derived struct{}

// New returns the CSINode store, which follows from, the newest version of each CSINode.
//
// The store is the CSINodes, by name, which is their Node's: an object store. Each one's drivers count the volumes its Node
// can attach, on its Node's entry.
func New(g *state.Gate, from *overlay.Source) *Store {
	return state.NewObjectStore[string, *storagev1.CSINode, Derived](from, state.WithGate(g))
}
