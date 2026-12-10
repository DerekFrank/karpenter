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

package expectations

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/events"
)

// The prediction store is written only through its Writer, a hydrator, which a controller never holds. A spec of a
// controller that reads predictions writes them through these, as the prediction source would.

// SetPrediction sets source's prediction p for workload in store, as prediction.Writer.Set does, and reports whether
// an active prediction changed.
func SetPrediction(store *prediction.Store, source types.NamespacedName, workload prediction.WorkloadReference, p *prediction.Prediction, createdAt time.Time) bool {
	return prediction.NewWriter(store).Set(source, workload, p, createdAt)
}

// DeletePrediction removes source's prediction, and its event, from store, as prediction.Writer.Delete does, and
// reports whether an active prediction changed.
func DeletePrediction(store *prediction.Store, source types.NamespacedName) bool {
	return prediction.NewWriter(store).Delete(source)
}

// MarkPredictionsHydrated marks store hydrated, as a prediction source does once it has listed what it predicts from.
func MarkPredictionsHydrated(store *prediction.Store) {
	prediction.NewWriter(store).MarkHydrated()
}

// RegisterPredictionTargetKinds makes store resolve pods to kinds, as prediction.Writer.RegisterTargetKinds does.
func RegisterPredictionTargetKinds(ctx context.Context, store *prediction.Store, informers cache.Informers, kinds ...schema.GroupKind) error {
	return prediction.NewWriter(store).RegisterTargetKinds(ctx, informers, kinds...)
}

// RecordPredictionEvent records e as the event decided for source at version on store, as prediction.Writer.RecordEvent
// does.
func RecordPredictionEvent(store *prediction.Store, source types.NamespacedName, version string, e events.Event) {
	prediction.NewWriter(store).RecordEvent(source, version, e)
}
