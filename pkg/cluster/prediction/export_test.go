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

package prediction

import (
	"sort"

	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// events returns the event recorded for each source (Writer.RecordEvent), ordered by source.
func (s *Store) events() []SourceEvent {
	var out []SourceEvent
	for source, e := range s.records.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Event != nil {
			out = append(out, sourceEventOf(source, e.Object.Event))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Source.String() < out[j].Source.String() })
	return out
}

// activeWorkloads returns the number of workloads with an active prediction.
func (s *Store) activeWorkloads() int {
	workloads := sets.New[WorkloadReference]()
	for _, e := range s.records.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Prediction != nil {
			workloads.Insert(e.Object.Workload)
		}
	}
	return len(workloads)
}
