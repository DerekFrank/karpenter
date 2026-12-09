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
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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
		ExpectSingletonReconciled(ctx, controller)
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(1))

		ExpectSingletonReconciled(ctx, controller)
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(1))

		RecordPredictionEvent(store, source, "2", stored("b"))
		ExpectSingletonReconciled(ctx, controller)
		Expect(recorder.Calls(events.PredictionStored)).To(Equal(2))
	})
	It("should publish nothing while the store records no event", func() {
		ExpectSingletonReconciled(ctx, controller)
		Expect(recorder.Events()).To(BeEmpty())
	})
})
