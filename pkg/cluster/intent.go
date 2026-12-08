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

	"sigs.k8s.io/karpenter/pkg/cluster/internal/intent"
)

// The intent and claim counters every kind's handles and claims count against, from pkg/cluster/internal/intent.
var (
	// IntentConflictsTotal counts the conflicts an intent handle's Update returned.
	IntentConflictsTotal = intent.ConflictsTotal
	// IntentRetriesTotal counts the conditional intent writes RetryOnConflict read and wrote again after a conflict.
	IntentRetriesTotal = intent.RetriesTotal
	// ClaimsExpiredTotal counts holds that expired before what they were reserved for counted itself or was released.
	ClaimsExpiredTotal = intent.ClaimsExpiredTotal
)

// RetryOnConflict runs write, which reads an entry, changes an intent field of it and Updates it, again after each
// conflict, up to retry.DefaultRetry's steps, counting each retry against the store and the field in
// IntentRetriesTotal. It's for a writer that can't requeue, such as one inside a scheduling pass; a controller that can
// requeue returns the conflict instead.
func RetryOnConflict(store, field opmetrics.Value, write func() error) error {
	return intent.RetryOnConflict(store, field, write)
}
