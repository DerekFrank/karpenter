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

// Package writer holds the write-only client a controller writes the API server through.
package writer

import "sigs.k8s.io/controller-runtime/pkg/client"

// Client is the write-only client a controller is given: it writes objects, their status and their subresources, such
// as a pod's eviction, through the overlay client, so that cluster state's stores hold each write once it returns.
// A controller reads what it acts on from cluster state's Readers, never through a client; only pkg/cluster, the
// operator and the wiring (controllers.NewControllers, the provider's main) hold a client.Reader. A *overlay.Client, and
// any client.Client, is one.
type Client interface {
	client.Writer
	client.StatusClient
	client.SubResourceClientConstructor
}
