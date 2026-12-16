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
	"time"

	"sigs.k8s.io/karpenter/pkg/controllers/nodeclaim/lifecycle"

	"context"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cluster/capacityquota"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"

	"github.com/awslabs/operatorpkg/option"
	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

// markForDeletion marks the NodeClaim's node for deletion as the disruption queue marks a command's candidate, outside
// its NodePool's disruption budget and with no TTL, and returns the permit, which Surrender unmarks.
func markForDeletion(s State, nodeClaimName string) *nodepool.DisruptionPermit {
	GinkgoHelper()
	permit, ok := Deletion(s).RequestDeletionPermit(nodeClaimName, 0, func(nodepool.Entry) bool { return true })
	Expect(ok).To(BeTrue(), "expected NodeClaim %s in cluster state", nodeClaimName)
	Expect(permit.Mark(true)).To(BeTrue(), "expected to mark NodeClaim %s for deletion", nodeClaimName)
	return permit
}

// nominate nominates the NodeClaim's node for a pending pod, as a scheduling pass does, for the nomination window of
// ctx's options, so only the window, or the NodeClaim going or being marked, ends the nomination.
func nominate(s State, ctx context.Context, nodeClaimName string) {
	GinkgoHelper()
	Expect(Nomination(s).Nominate(ctx, nodeClaimName)).
		To(BeTrue(), "expected to nominate NodeClaim %s", nodeClaimName)
}

// Nomination is the provisioner's handle of the State's nominations, for a spec that nominates as the provisioner does.
func Nomination(s State) *nodeclaim.Nomination {
	return nodeclaim.NewNomination(s.NodeClaims.Reader, env.Clock, s.NodeClaimWriters.Nominated)
}

// BufferPods is the provisioner's handle of the State's buffer pod counts.
func BufferPods(s State) *nodeclaim.BufferPods {
	return nodeclaim.NewBufferPods(s.NodeClaims.Reader, s.NodeClaimWriters.BufferPods)
}

// PodScheduling is the provisioner's handle of what it decides about each pod.
func PodScheduling(s State) *pod.Scheduling {
	return pod.NewScheduling(env.Clock, s.PodWriters.Scheduling, s.PodWriters.Placement)
}

// Progresses is the pod metrics' handle of what they've seen of each pod.
func Progresses(s State) *pod.Progresses { return pod.NewProgresses(s.PodWriters.Progress) }

// Marks is the handle of the deletion marks Deletion marks through, for a spec that takes a mark apart from its budget
// permit.
func Marks(s State) *nodeclaim.Marks {
	return nodeclaim.NewMarks(env.Clock, s.NodeClaimWriters.Deleting)
}

// Deletion is the disruption queue's handle of the deletion marks and disruption budgets.
func Deletion(s State) *nodepool.Deletion {
	return nodepool.NewDeletion(env.Clock, s.NodeClaims.Reader, Marks(s), s.NodePoolWriters.Disrupting)
}

// Hydrated returns whether the state is hydrated, as the gate RegisterControllers holds the controllers behind waits
// for: every store New built has synced, and every hook await joined is hydrated. Unlike the gate's Hydrated, it
// doesn't open the gate.
func Hydrated(s State) bool {
	name, _ := statetest.Pending(s.gate)
	return name == ""
}

// WaitingOn returns the first store or hook the gate waits on, in the order they joined, and what it says it waits on,
// or "", "" once the state is hydrated.
func WaitingOn(s State) (name, detail string) { return statetest.Pending(s.gate) }

// Usage is the provisioner's handle of the permits against the NodePools' resource limits.
func Usage(s State) *nodepool.Usage {
	return nodepool.NewUsage(env.Clock, s.NodePoolWriters.Usage, func() time.Duration { return lifecycle.LaunchTimeout })
}

// QuotaUsage is the provisioner's handle of the permits against the CapacityQuotas.
func QuotaUsage(s State) *capacityquota.Usage {
	return capacityquota.NewUsage(env.Clock, s.CapacityQuotas.Reader, s.CapacityQuotaWriters.Used, func() time.Duration { return lifecycle.LaunchTimeout })
}

// Registrations is the NodeClaim lifecycle controller's handle of the NodePools' launch outcomes.
func Registrations(s State) *nodepool.Registrations {
	return nodepool.NewRegistrations(s.NodePoolWriters.Registration)
}

// DriftBackoffs is disruption's handle of the NodePools' drift back-off.
func DriftBackoffs(s State) *nodepool.DriftBackoffs {
	return nodepool.NewDriftBackoffs(s.NodePools.Reader, s.NodePoolWriters.DriftBackoff)
}

// Publish makes its the instance types the fake provider s is built over resolves for the NodeClass ref names, and
// returns once s holds them, for a spec or a benchmark of a State built without the env-run NodeClass controller: it
// sets them, which resolves the NodeClass again once the provider's offering source has observed it, and has the source
// observe the NodeClass, as the NodeClass controller does, while it hasn't resolved it at its current version.
func Publish(s State, ref v1.NodeClassReference, its cloudprovider.InstanceTypes) error {
	s.cloudProvider.(*fake.CloudProvider).SetInstanceTypesForNodeClass(ref.Name, its)
	e, ok := nodeclass.Get(s.NodeClasses, ref)
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Group: ref.Group, Resource: ref.Kind}, ref.Name)
	}
	if r, _ := instancetype.Resolved(s.InstanceTypes, ref); r != instancetype.Pending {
		return nil
	}
	return s.cloudProvider.Offerings().Observe(context.Background(), ref, e.Object)
}

// Drop has the provider's offering source drop the NodeClass ref names, as it does once the NodeClass is gone.
func Drop(s State, ref v1.NodeClassReference) {
	Expect(s.cloudProvider.Offerings().Observe(context.Background(), ref, nil)).To(Succeed())
}

// Shape is the shape of the NodeClass's instance types as s holds them, which a spec that publishes
// adjustments as the NodeOverlay evaluation does records as its evaluation (nodeoverlay.Adjustments.Publish).
func Shape(s State, ref v1.NodeClassReference) int64 {
	st, _ := s.InstanceTypes.Statuses.Get(ref)
	return st.Derived.Shape
}

// Feed is the NodeClass controller of s, which hands provider's offering source each NodeClass, for a spec of a State
// built without the env-run controller.
func Feed(s State, provider cloudprovider.CloudProvider) *instancetype.Controller {
	return instancetype.NewController(provider.Offerings(), s.NodeClasses)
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
