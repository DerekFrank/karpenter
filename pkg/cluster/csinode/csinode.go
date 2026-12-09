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

// Package csinode holds the CSINode store, whose drivers count on their Nodes' usage. See pkg/state/AGENTS.md.
package csinode

import (
	storagev1 "k8s.io/api/storage/v1"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
)

// Entry is a CSINode's entry.
type Entry = state.Entry[*storagev1.CSINode, struct{}]

// Reader reads the CSINode store. Hand-written until state-gen generates it (B3).
type Reader = state.Reader[string, *storagev1.CSINode, struct{}]

// Store is the CSINodes, by name, which is their Node's: an object store. Each one's drivers count the volumes its Node
// can attach, on its Node's entry. Hand-written until state-gen generates it (B3).
type Store = state.Store[string, *storagev1.CSINode, struct{}]

// New returns the CSINode store, which follows from, the newest version of each CSINode.
func New(from *overlay.Source) *Store {
	return state.NewObjectStore[string, *storagev1.CSINode, struct{}](from)
}
