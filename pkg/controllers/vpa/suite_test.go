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

package vpa_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/controllers/vpa"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var ctx context.Context

func TestAPIs(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "VPA Events")
}

var _ = Describe("Controller", func() {
	var store *prediction.Store
	var recorder *test.EventRecorder
	var controller *vpa.Controller
	source := types.NamespacedName{Namespace: "default", Name: "vpa"}
	stored := func(uid string) events.Event {
		return events.Event{InvolvedObject: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "vpa", Namespace: "default", UID: types.UID(uid)}},
			Type: corev1.EventTypeNormal, Reason: events.PredictionStored, Message: "stored", DedupeValues: []string{uid}}
	}
	BeforeEach(func() {
		store = prediction.NewStore(nil)
		recorder = test.NewEventRecorder()
		controller = vpa.NewController(store, recorder)
	})

	It("should publish each recorded event once per source version", func() {
		RecordPredictionEvent(store, source, "1", stored("a"))
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(1))

		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(1))

		RecordPredictionEvent(store, source, "2", stored("b"))
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(2))
	})
	It("should publish nothing while the store records no event", func() {
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		Expect(recorder.Events()).To(BeEmpty())
	})
	It("should publish an event again once its source is gone and back", func() {
		RecordPredictionEvent(store, source, "1", stored("a"))
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		DeletePrediction(store, source)
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		RecordPredictionEvent(store, source, "1", stored("a"))
		ExpectReconciled(ctx, controller, reconcile.Request{NamespacedName: source})
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(2))
	})
	It("should wake on each source whose event appears, goes, or moves to another version, and on nothing else", func() {
		var mu sync.Mutex
		var woken []types.NamespacedName
		keys := func() []types.NamespacedName {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(woken)
		}
		stop := statetest.Notified(store.EventSource(), func(r reconcile.Request) {
			mu.Lock()
			defer mu.Unlock()
			woken = append(woken, r.NamespacedName)
		})
		defer stop()

		RecordPredictionEvent(store, source, "1", stored("a"))
		Eventually(keys).Should(Equal([]types.NamespacedName{source}))
		// A change of the source's prediction, or an event recorded again at its version, isn't one of its event.
		SetPrediction(store, source, prediction.WorkloadReference{}, &prediction.Prediction{}, time.Now())
		RecordPredictionEvent(store, source, "1", stored("a"))
		Consistently(keys).Should(HaveLen(1))
		RecordPredictionEvent(store, source, "2", stored("b"))
		Eventually(keys).Should(Equal([]types.NamespacedName{source, source}))
		DeletePrediction(store, source)
		Eventually(keys).Should(Equal([]types.NamespacedName{source, source, source}))
	})
})
