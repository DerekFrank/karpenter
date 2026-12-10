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

// Package volumeattachment holds the VolumeAttachment store, whose attachments a Node's termination waits to detach.
// See pkg/cluster/AGENTS.md.
package volumeattachment

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	storagev1 "k8s.io/api/storage/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"
)

// Derived are the fields derived about a VolumeAttachment: none.
//
// +state:derived:store=VolumeAttachment,key=string,object=*storagev1.VolumeAttachment
type Derived struct{}

// ByNode indexes the VolumeAttachments by the Node they attach to, spec.nodeName.
var ByNode = state.IndexOn(func(_ string, e Entry) []string {
	if e.Object.Spec.NodeName == "" {
		return nil
	}
	return []string{e.Object.Spec.NodeName}
})

// New returns the VolumeAttachment store, which follows from, the newest version of each VolumeAttachment.
//
// The store is the VolumeAttachments, by name: an object store, indexed by the Node each attaches to (ByNode).
func New(g *state.Gate, from *overlay.Source) *Store {
	return state.NewObjectStore[string, *storagev1.VolumeAttachment, Derived](from, state.WithGate(g), state.WithIndex(ByNode))
}

// OfNode returns the VolumeAttachments to the Node, read-only.
func OfNode(attachments Reader, node string) []*storagev1.VolumeAttachment {
	var out []*storagev1.VolumeAttachment
	for _, e := range ByNode.List(attachments, node, client.UnsafeDisableDeepCopy) {
		out = append(out, e.Object)
	}
	return out
}
