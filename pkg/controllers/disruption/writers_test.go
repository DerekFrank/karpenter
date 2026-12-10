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

package disruption_test

import (
	"context"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/samber/lo"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/prediction"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

// switchClient is a client.Client that writes through the client a spec last switched it to, so that the suite's
// provisioner and queue, which claim their holds once per cluster state, can write through a failing client for one
// spec. Use switches it until the spec ends.
type switchClient struct {
	current atomic.Pointer[client.Client]
}

func newSwitchClient(c client.Client) *switchClient {
	s := &switchClient{}
	s.current.Store(&c)
	return s
}

// Use switches the client to c until the spec ends.
func (s *switchClient) Use(c client.Client) {
	prev := s.current.Swap(&c)
	DeferCleanup(func() { s.current.Store(prev) })
}

func (s *switchClient) c() client.Client { return *s.current.Load() }

func (s *switchClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return s.c().Get(ctx, key, obj, opts...)
}
func (s *switchClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return s.c().List(ctx, list, opts...)
}
func (s *switchClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	return s.c().Apply(ctx, obj, opts...)
}
func (s *switchClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return s.c().Create(ctx, obj, opts...)
}
func (s *switchClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return s.c().Delete(ctx, obj, opts...)
}
func (s *switchClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return s.c().Update(ctx, obj, opts...)
}
func (s *switchClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return s.c().Patch(ctx, obj, patch, opts...)
}
func (s *switchClient) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	return s.c().DeleteAllOf(ctx, obj, opts...)
}
func (s *switchClient) Status() client.SubResourceWriter { return s.c().Status() }
func (s *switchClient) SubResource(subResource string) client.SubResourceClient {
	return s.c().SubResource(subResource)
}
func (s *switchClient) Scheme() *runtime.Scheme     { return s.c().Scheme() }
func (s *switchClient) RESTMapper() meta.RESTMapper { return s.c().RESTMapper() }
func (s *switchClient) GroupVersionKindFor(obj runtime.Object) (schema.GroupVersionKind, error) {
	return s.c().GroupVersionKindFor(obj)
}
func (s *switchClient) IsObjectNamespaced(obj runtime.Object) (bool, error) {
	return s.c().IsObjectNamespaced(obj)
}

// newProvisioner returns a provisioner over the cluster state s that writes through kubeClient, unregistered.
func newProvisioner(s karpentercluster.State, kubeClient client.Client, predictions *prediction.Store) *provisioning.Provisioner {
	return provisioning.NewProvisioner(kubeClient, recorder, cloudProvider, s.NodeClaims, s.Nodes.Reader, s.Pods, s.Cluster.Reader,
		s.DaemonSets.Reader, s.InstanceTypes, s.NodePools, s.CapacityQuotas, env.Clock, draDevices, virtualPodCache, predictions, s.Lookup, s.PDBs.Reader, s.CapacityBuffers.Reader, s.ResourceSlices.Reader, s.PVCs.Reader)
}

// buildWriters builds the provisioner, over the prediction store predictions, and the queue over cs, writing through
// suiteClient, registers them, which claims the holds they write, and builds the disruption controller over them.
func buildWriters(predictions *prediction.Store) {
	GinkgoHelper()
	prov = newProvisioner(cs, suiteClient, predictions)
	driftBackoff = disruption.NewDriftBackoff(env.Clock, cs.NodePools.Reader)
	*queue = lo.FromPtr(disruption.NewQueue(suiteClient, recorder, cs.NodeClaims, cs.Nodes.Reader, cs.NodePools, env.Clock, prov, cs.Replicas, driftBackoff))
	ExpectRegistered(ctx, env, prov, queue)
	disruptionController = disruption.NewController(ctx, env.Clock, env.Overlay, prov, cloudProvider, recorder, cs.NodeClaims, cs.Nodes, cs.Cluster.Reader,
		cs.Pods.Reader, cs.InstanceTypes, cs.RepairPolicyMatcher, cs.NodePools, queue, disruption.WithMethods(NewMethodsWithNopValidator()...))
}

// useState replaces cs, for the rest of the spec, with a fresh cluster state whose provisioner schedules with the
// prediction store predictions: each writer claims its holds once per cluster state, so a spec that needs a writer
// built differently builds them all over a State of its own.
func useState(predictions *prediction.Store) {
	GinkgoHelper()
	cs = NewClusterState(ctx, env, cloudProvider, WithClusterOptions(karpentercluster.WithRepairPolicyMatcher(repairPolicyMatcher)))
	buildWriters(predictions)
}

// recordNomination records, through the provisioner, a scheduling pass that placed the pending pod podName on the
// NodeClaim's node, which nominates the node for the nomination window of ctx's options unless the NodeClaim refuses it.
func recordNomination(nodeClaimName, podName string) {
	GinkgoHelper()
	pending := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "nominations", Name: podName}}
	prov.RecordResults(ctx, recorder, pscheduling.Results{ExistingNodes: []*pscheduling.ExistingNode{
		{NodeView: nodeclaim.ViewOfNodeClaim(nodeClaimEntryOf(&v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeClaimName}})), Pods: []*corev1.Pod{pending}},
	}})
}

// expectNominated nominates the NodeClaim's node for a pending pod through the provisioner, for the nomination window
// of ctx's options. The pod is a name no pod has, so only the TTL ends the nomination.
func expectNominated(nodeClaimName string) {
	GinkgoHelper()
	recordNomination(nodeClaimName, "pending-for-"+nodeClaimName)
	Expect(nodeclaim.Nominated(nodeClaimEntryOf(&v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeClaimName}}))).To(BeTrue(), "expected to nominate NodeClaim %s", nodeClaimName)
}

// expectBufferPods places, through a provisioning pass with CapacityBuffer on, counts[nodeClaim] virtual pods of a
// ready CapacityBuffer pinned to each NodeClaim's node, which is how the provisioner records the buffer pods on the
// NodeClaims. Each call replaces the buffers of the last, so an empty counts clears them. It turns CapacityBuffer on in
// ctx for the rest of the spec, so that disruption simulates the virtual pods the provisioner placed.
func expectBufferPods(counts map[*v1.NodeClaim]int) {
	GinkgoHelper()
	opts := lo.FromPtr(options.FromContext(ctx))
	opts.FeatureGates.CapacityBuffer = true
	ctx = options.ToContext(ctx, &opts)
	for _, pod := range virtualPodCache.GetAll(ctx) {
		virtualPodCache.RemoveEntry(client.ObjectKey{Namespace: pod.Namespace, Name: pod.Annotations[autoscalingv1beta1.BufferNameAnnotation]})
	}
	for nodeClaim, n := range counts {
		cb := test.ReadyBuffer("buffer-for-"+nodeClaim.Name, int32(n))
		virtualPodCache.UpdateEntry(cb, corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			NodeSelector: map[string]string{corev1.LabelHostname: nodeclaim.ViewOfNodeClaim(nodeClaimEntryOf(nodeClaim)).HostName()},
			Containers: []corev1.Container{{Name: "buffer", Image: "buffer", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m")},
			}}},
		}})
	}
	// The pass batches its trigger for a window on the suite's fake clock, which the spec steps past.
	prov.TriggerReconcile()
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		ExpectSingletonReconciled(ctx, prov)
	}()
	Eventually(func() bool {
		select {
		case <-done:
			return true
		default:
		}
		if env.Clock.HasWaiters() {
			env.Clock.Step(options.FromContext(ctx).BatchMaxDuration)
		}
		return false
	}).Should(BeTrue())
	for nodeClaim := range counts {
		Expect(nodeclaim.BufferPodsOf(nodeClaimEntryOf(nodeClaim))).To(Equal(counts[nodeClaim]), "expected buffer pods on NodeClaim %s", nodeClaim.Name)
	}
}
