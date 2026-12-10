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

package pod

import (
	"context"
	"fmt"

	"github.com/awslabs/operatorpkg/state"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// NodeForPod returns the Node the pod is bound to, read through the client.
//
// Deprecated: read the Node from the Node store with NodeForPodFrom.
func NodeForPod(ctx context.Context, c client.Client, p *corev1.Pod) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: p.Spec.NodeName}, node); err != nil {
		return nil, fmt.Errorf("getting node, %w", err)
	}
	return node, nil
}

// NodeForPodFrom returns the Node the pod is bound to, as nodes holds it, or a NotFound error when nodes doesn't hold
// it. The Node is the store's own, which the caller only reads.
func NodeForPodFrom[D any](nodes state.Reader[string, *corev1.Node, D], p *corev1.Pod) (*corev1.Node, error) {
	e, ok := nodes.Get(p.Spec.NodeName, client.UnsafeDisableDeepCopy)
	if !ok {
		return nil, fmt.Errorf("getting node, %w", apierrors.NewNotFound(corev1.Resource("nodes"), p.Spec.NodeName))
	}
	return e.Object, nil
}
