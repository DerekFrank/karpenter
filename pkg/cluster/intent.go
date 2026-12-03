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

package cluster

import (
	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/apis"
	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/state"
)

// The resources the errors of an Update of an intent name, by the store the intent's entry is in.
var (
	nodeClaimResource     = schema.GroupResource{Group: apis.Group, Resource: "nodeclaims"}
	nodePoolResource      = schema.GroupResource{Group: apis.Group, Resource: "nodepools"}
	podResource           = schema.GroupResource{Resource: "pods"}
	capacityQuotaResource = schema.GroupResource{Group: autoscalingv1beta1.Group, Resource: "capacityquotas"}
)

func intentLabels(store, field opmetrics.Value) map[string]string {
	return map[string]string{metrics.StoreLabel: store.Name, metrics.IntentFieldLabel: field.Name}
}

// newIntent returns the handle of an intent of store, named for the errors its Update returns, whose conflicts
// IntentConflictsTotal counts against storeValue and fieldValue.
func newIntent[K comparable, O, D, I, V any](store *state.Store[K, O, D, I], resource schema.GroupResource, storeValue, fieldValue opmetrics.Value,
	field func(*I) *state.Intended[V]) *state.Intent[K, O, D, I, V] {
	labels := intentLabels(storeValue, fieldValue)
	return state.NewIntent(store, field).Named(resource, fieldValue.Name, func() { IntentConflictsTotal.Inc(labels) })
}

// observeIntentAttempts is called with the attempts each RetryOnConflict took and what it returned, for tests.
var observeIntentAttempts = func(store, field opmetrics.Value, attempts int, err error) {}

// RetryOnConflict runs write, which reads an entry, changes an intent field of it and Updates it, as
// retry.RetryOnConflict does with retry.DefaultRetry: again after each conflict, up to its steps. It counts each retry
// against the store and the field in IntentRetriesTotal. It's for a writer that can't requeue, such as one inside a
// scheduling pass; a controller that can requeue returns the conflict instead.
func RetryOnConflict(store, field opmetrics.Value, write func() error) error {
	labels := intentLabels(store, field)
	var attempts int
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if attempts++; attempts > 1 {
			IntentRetriesTotal.Inc(labels)
		}
		return write()
	})
	observeIntentAttempts(store, field, attempts, err)
	return err
}

// writeIntent writes value, with its Until, to key's field through h, as a Get, a change and an Update, again on a
// conflict, for a write whose value doesn't depend on the one it replaces, such as a deletion mark. It writes nothing
// to an entry that holds value already, nor to one that doesn't exist, and returns a Conflict error once its retries
// run out.
func writeIntent[K comparable, O, D, I any, V comparable](r state.Reader[K, O, D, I], h *state.Intent[K, O, D, I, V], field func(*I) *state.Intended[V],
	store, fieldValue opmetrics.Value, key K, value state.Intended[V]) error {
	if e, ok := r.Get(key, client.UnsafeDisableDeepCopy); !ok || *field(&e.Intent) == value {
		return nil
	}
	return client.IgnoreNotFound(RetryOnConflict(store, fieldValue, func() error {
		e, _ := r.Get(key)
		if f := field(&e.Intent); *f != value {
			*f = value
			return h.Update(key, &e)
		}
		return nil
	}))
}
