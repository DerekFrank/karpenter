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
	"context"
	"sync"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"

	"github.com/awslabs/operatorpkg/option"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"

	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

// derivedOf is the fields derived about key, read from its entry without a copy, as DerivedOf reads them.
func derivedOf[K comparable, O, D any](r state.Reader[K, O, D], key K) D {
	e, _ := r.Get(key, client.UnsafeDisableDeepCopy)
	return e.Derived
}

// markForDeletion marks the NodeClaim's node for deletion as the disruption queue marks a command's candidate, outside
// its NodePool's disruption budget and with no TTL, and returns the hold, which Release unmarks.
func markForDeletion(s State, nodeClaimName string) *nodepool.DisruptionHold {
	GinkgoHelper()
	hold, ok := Deletion(s).Reserve(nodeClaimName, 0, func(nodepool.Entry) bool { return true })
	Expect(ok).To(BeTrue(), "expected NodeClaim %s in cluster state", nodeClaimName)
	Expect(hold.Mark(true)).To(BeTrue(), "expected to mark NodeClaim %s for deletion", nodeClaimName)
	return hold
}

// nominate nominates the NodeClaim's node for a pending pod, as a scheduling pass does, for the nomination window of
// ctx's options. The pod is a name no pod has, so only the TTL ends the nomination.
func nominate(s State, ctx context.Context, nodeClaimName string) {
	GinkgoHelper()
	Expect(Nomination(s).Nominate(ctx, nodeClaimName, types.NamespacedName{Namespace: "nominations", Name: "pending-for-" + nodeClaimName})).
		To(BeTrue(), "expected to nominate NodeClaim %s", nodeClaimName)
}

// writer is a key of the handles a spec claims on a State's stores, as the writer of each claims them in its
// Register: by the store the field is on, and the field.
type writer struct {
	store any
	field string
}

// handles are the handles specs claimed, by writer, each claimed once: a field's holds have one claimant per store.
var handles sync.Map

// claimed returns the handle of the field on store, claiming it with claim the first time a spec asks for it.
func claimed[T any](store any, field string, claim func() T) T {
	v, _ := handles.LoadOrStore(writer{store: store, field: field}, sync.OnceValue(claim))
	return v.(func() T)()
}

// Nomination is the provisioner's handle of the State's nominations, for a spec that nominates as the provisioner does.
func Nomination(s State) *nodeclaim.Nomination {
	return claimed(s.NodeClaims, "Nominations", func() *nodeclaim.Nomination {
		return nodeclaim.NewNomination(nodeclaim.Fields.Nominations.Holds(s.NodeClaims))
	})
}

// BufferPods is the provisioner's handle of the State's buffer pod counts.
func BufferPods(s State) *nodeclaim.BufferPods {
	return claimed(s.NodeClaims, "BufferPods", func() *nodeclaim.BufferPods {
		return nodeclaim.NewBufferPods(s.NodeClaims.Reader, nodeclaim.Fields.BufferPods.Holds(s.NodeClaims))
	})
}

// PodScheduling is the provisioner's handle of what it decides about each pod.
func PodScheduling(s State) *pod.Scheduling {
	return claimed(s.Pods, "Scheduling", func() *pod.Scheduling {
		return pod.NewScheduling(env.Clock, s.Pods.Reader, pod.Fields.Scheduling.Holds(s.Pods))
	})
}

// Progresses is the pod metrics' handle of what they've seen of each pod.
func Progresses(s State) *pod.Progresses {
	return claimed(s.Pods, "Progress", func() *pod.Progresses { return pod.NewProgresses(pod.Fields.Progress.Holds(s.Pods)) })
}

// Marks is the handle of the deletion marks Deletion marks through, for a spec that takes a mark apart from its budget
// hold.
func Marks(s State) *nodeclaim.Marks {
	return claimed(s.NodeClaims, "Deleting", func() *nodeclaim.Marks {
		return nodeclaim.NewMarks(nodeclaim.Fields.Deleting.Holds(s.NodeClaims))
	})
}

// Deletion is the disruption queue's handle of the deletion marks and disruption budgets.
func Deletion(s State) *nodepool.Deletion {
	return claimed(s.NodePools, "Disruption", func() *nodepool.Deletion {
		return nodepool.NewDeletion(env.Clock, s.NodeClaims.Reader, Marks(s), nodepool.Fields.Disruption.Holds(s.NodePools))
	})
}

// Hydrated returns whether the state is hydrated, as the gate RegisterControllers holds the controllers behind waits
// for: every store, and every DerivedField into it, has applied what its sources held (Synced), the PVC driver feed has
// resolved its initial list, without --ignore-dra-requests the device allocation feed has seeded the Devices from every
// ResourceClaim, and, with the PredictionEnabled feature gate and WithPredictions, a prediction source has hydrated the
// prediction store (Unsynced); the instance type feed has finished its first attempt at every NodeClass's
// current generation, whether it published or failed, so that one broken NodeClass doesn't hold every controller; and,
// with the NodeOverlay feature gate, the NodeOverlay evaluation has matched the overlays against the instance types
// of every published NodeClass a NodePool references (Unfed).
func Hydrated(s State) bool { return s.unsynced() == "" && s.unfed() == "" }

// Unsynced returns the first store, in dependency order, that hasn't synced, or "" once all have.
func Unsynced(s State) string { return s.unsynced() }

// Unfed returns the first NodeClass the instance type feed, or the NodeOverlay evaluation, hasn't caught up with, or ""
// once it has every one.
func Unfed(s State) string { return s.unfed() }

// UsageReservations is the provisioner's handle of the reservations against the NodePools' resource limits.
func UsageReservations(s State) *nodepool.UsageReservations {
	return claimed(s.NodePools, "Usage", func() *nodepool.UsageReservations {
		return nodepool.NewUsageReservations(nodepool.Fields.Usage.Holds(s.NodePools))
	})
}

// QuotaReservations is the provisioner's handle of the reservations against the CapacityQuotas.
func QuotaReservations(s State) *capacityquota.Reservations {
	return claimed(s.CapacityQuotas, "Used", func() *capacityquota.Reservations {
		return capacityquota.NewReservations(s.CapacityQuotas.Reader, capacityquota.Fields.Used.Holds(s.CapacityQuotas))
	})
}

// Registrations is the NodeClaim lifecycle controller's handle of the NodePools' launch outcomes.
func Registrations(s State) *nodepool.Registrations {
	return claimed(s.NodePools, "Registration", func() *nodepool.Registrations {
		return nodepool.NewRegistrations(s.NodePools.Reader, nodepool.Fields.Registration.Holds(s.NodePools))
	})
}

// DriftBackoffs is disruption's handle of the NodePools' drift back-off.
func DriftBackoffs(s State) *nodepool.DriftBackoffs {
	return claimed(s.NodePools, "DriftBackoff", func() *nodepool.DriftBackoffs {
		return nodepool.NewDriftBackoffs(s.NodePools.Reader, nodepool.Fields.DriftBackoff.Holds(s.NodePools),
			nodepool.Fields.DriftWindow.Holds(s.NodePools))
	})
}

// Publisher is the instance type feed's handle, for a spec of a State built without the env-run feed, which claims it
// otherwise.
func Publisher(s State) *instancetype.Publisher {
	return claimed(s.NodeClasses, "Published", func() *instancetype.Publisher {
		var published, attempted []*nodeclass.GenerationHolds
		for _, k := range s.NodeClasses.Kinds() {
			published = append(published, nodeclass.Fields.Published.Holds(k.Store))
			attempted = append(attempted, nodeclass.Fields.Attempted.Holds(k.Store))
		}
		return instancetype.NewPublisher(s.InstanceTypes, nodeclass.NewFeed(s.NodeClasses, published, attempted))
	})
}

// Evaluations is the NodeOverlay evaluation's handle of each NodeClass's OverlaysEvaluated, for a spec that publishes
// adjustments as the evaluation does: Adjustments.Publish, then Evaluations.Record.
func Evaluations(s State) *nodeclass.Evaluations {
	return claimed(s.NodeClasses, "OverlaysEvaluated", func() *nodeclass.Evaluations {
		var overlays []*nodeclass.GenerationHolds
		for _, k := range s.NodeClasses.Kinds() {
			overlays = append(overlays, nodeclass.Fields.OverlaysEvaluated.Holds(k.Store))
		}
		return nodeclass.NewEvaluations(s.NodeClasses, overlays)
	})
}

// Feed is an instance type feed of s, asking provider, registered once per State so that it claims the NodeClasses'
// feed status, for a spec of a State built without the env-run feed, which claims it otherwise. A State's later calls
// return the first feed, whatever provider they name.
func Feed(s State, provider cloudprovider.CloudProvider) *instancetype.Controller {
	return claimed(s.NodeClasses, "Feed", func() *instancetype.Controller {
		feed := instancetype.NewController(provider, s.NodeClasses, s.InstanceTypes)
		if err := test.RegisterUnstarted(context.Background(), feed); err != nil {
			panic(err)
		}
		return feed
	})
}

// testFinalizer holds an object a spec deletes as being deleted.
const testFinalizer = "karpenter.sh/test-finalizer"

// env is the suite's environment, which the package's own specs write through, as the suite's do.
var env *test.Environment

// UseEnvironment gives the package's own specs the suite's environment.
func UseEnvironment(e *test.Environment) { env = e }

// testContext is the context the package's own specs build cluster state with: the test options, with fields.
func testContext(fields ...test.OptionsFields) context.Context {
	return options.ToContext(context.Background(), test.Options(fields...))
}

// newSuiteState builds cluster state over the suite's overlay and closes it once the spec ends.
func newSuiteState(ctx context.Context, opts ...option.Function[Options]) State {
	GinkgoHelper()
	s := New(ctx, env.Clock, env.Overlay, fake.NewCloudProvider(), opts...)
	DeferCleanup(s.Close)
	return s
}

// apply creates or updates each object through env.Client, spec then status, as the object gives them, and reads it
// back. An object being deleted keeps the finalizers that hold it. env.Client returns once every store following the
// written kind holds each write.
func apply(objs ...client.Object) {
	GinkgoHelper()
	ctx := context.Background()
	for _, obj := range objs {
		want := obj.DeepCopyObject().(client.Object)
		Expect(retry.OnError(retry.DefaultBackoff, func(err error) bool {
			return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err)
		},
			func() error {
				current := want.DeepCopyObject().(client.Object)
				next := want.DeepCopyObject().(client.Object)
				if err := env.Client.Get(ctx, client.ObjectKeyFromObject(want), current); err != nil {
					if !apierrors.IsNotFound(err) {
						return err
					}
					next.SetResourceVersion("")
					next.SetUID("")
					if err := env.Client.Create(ctx, next); err != nil {
						return err
					}
					current = next
				} else {
					next.SetResourceVersion(current.GetResourceVersion())
					next.SetUID(current.GetUID())
					next.SetDeletionTimestamp(current.GetDeletionTimestamp())
					if !current.GetDeletionTimestamp().IsZero() {
						// An object being deleted keeps the finalizers that hold it.
						next.SetFinalizers(current.GetFinalizers())
					}
					if err := env.Client.Update(ctx, next); err != nil {
						return err
					}
					current = next
				}
				status := want.DeepCopyObject().(client.Object)
				status.SetResourceVersion(current.GetResourceVersion())
				status.SetUID(current.GetUID())
				status.SetDeletionTimestamp(current.GetDeletionTimestamp())
				status.SetFinalizers(current.GetFinalizers())
				if err := env.Client.Status().Update(ctx, status); err != nil && !apierrors.IsNotFound(err) {
					return err
				}
				return nil
			})).To(Succeed())
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	}
}

// remove deletes each object through env.Client, dropping its finalizers first, and returns once it's gone.
func remove(objs ...client.Object) {
	GinkgoHelper()
	ctx := context.Background()
	for _, obj := range objs {
		err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
			current := obj.DeepCopyObject().(client.Object)
			if err := env.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
				return err
			}
			if len(current.GetFinalizers()) == 0 {
				return nil
			}
			current.SetFinalizers(nil)
			return env.Client.Update(ctx, current)
		})
		if !apierrors.IsNotFound(err) {
			Expect(err).ToNot(HaveOccurred())
		}
		zero := int64(0)
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj.DeepCopyObject().(client.Object), &client.DeleteOptions{GracePeriodSeconds: &zero}))).To(Succeed())
	}
}

// markDeleting deletes the object through env.Client with a finalizer that holds it, so that it's being deleted, and
// reads it back.
func markDeleting(obj client.Object) {
	GinkgoHelper()
	ctx := context.Background()
	Expect(retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current := obj.DeepCopyObject().(client.Object)
		if err := env.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		if !current.GetDeletionTimestamp().IsZero() {
			return nil
		}
		current.SetFinalizers(append(current.GetFinalizers(), testFinalizer))
		return env.Client.Update(ctx, current)
	})).To(Succeed())
	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj.DeepCopyObject().(client.Object)))).To(Succeed())
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
}
