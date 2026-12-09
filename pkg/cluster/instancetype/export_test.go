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

package instancetype

import (
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
)

// EveryNodeClassQueue is the queue the provider's change source adds to: a request with an empty name is added as each
// NodeClass nodeClasses holds, by each of Add, AddAfter and AddRateLimited.
func EveryNodeClassQueue(queue workqueue.TypedRateLimitingInterface[reconcile.Request], nodeClasses *nodeclass.Stores) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return everyNodeClassQueue{TypedRateLimitingInterface: queue, nodeClasses: nodeClasses}
}
