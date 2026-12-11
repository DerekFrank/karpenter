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
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	cpfake "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/clusterwide"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// startState starts the state's node, NodeClass and NodePool object stores, as State.RegisterHydrators does under the manager, marks srcs
// synced, as the informers sync, and returns once the stores are synced. t is a spec's GinkgoT() or a benchmark's *testing.B.
func startState(t interface {
	Helper()
	Fatal(args ...any)
}, ctx context.Context, s State, srcs *statetest.Objects) {
	t.Helper()
	stores := []interface{ Start(context.Context) error }{s.NodeClaims, s.Nodes, s.Pods, s.csiNodes, s.NodePools, s.DaemonSets, s.VolumeAttachments}
	for _, k := range s.NodeClasses.Kinds() {
		stores = append(stores, k.Store)
	}
	for _, store := range stores {
		go func() { _ = store.Start(ctx) }()
	}
	srcs.SetSynced()
	for deadline := time.Now().Add(10 * time.Second); !s.NodeClaims.Synced() || !s.Nodes.Synced() || !s.Cluster.Synced(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("cluster state didn't sync")
		}
	}
}

// unsyncedState builds cluster state over sources that haven't synced, holding objs, as informers before their first
// List would once they deliver it.
func unsyncedState(ctx context.Context, cloudProvider cloudprovider.CloudProvider, objs ...client.Object) (State, *statetest.Objects) {
	srcs := statetest.NewUnsyncedObjects()
	for _, obj := range objs {
		srcs.Hold(obj)
	}
	s := New(ctx, clock.RealClock{}, srcs.Client(Kinds(ctx)...), cloudProvider)
	registerSources(s, srcs)
	return s, srcs
}

// listSynced checks cluster state against a List of the API server: no NodeClaim cluster state holds is unlaunched, and
// it holds every managed NodeClaim and every Node the API server does.
func listSynced(ctx context.Context, kubeClient client.Client, cloudProvider cloudprovider.CloudProvider, s State) bool {
	GinkgoHelper()
	held := sets.New[string]()
	for name, e := range s.NodeClaims.List(client.UnsafeDisableDeepCopy) {
		if e.Object.Status.ProviderID == "" {
			return false
		}
		held.Insert(name)
	}
	nodeClaims := &v1.NodeClaimList{}
	Expect(kubeClient.List(ctx, nodeClaims)).To(Succeed())
	nodes := &corev1.NodeList{}
	Expect(kubeClient.List(ctx, nodes)).To(Succeed())
	tracked := sets.New[string]()
	for name := range s.Nodes.List(client.UnsafeDisableDeepCopy) {
		tracked.Insert(name)
	}
	for i := range nodeClaims.Items {
		if nodeClaim := &nodeClaims.Items[i]; nodeclaimutils.IsManaged(nodeClaim, cloudProvider) && !held.Has(nodeClaim.Name) {
			return false
		}
	}
	for _, node := range nodes.Items {
		if !tracked.Has(node.Name) {
			return false
		}
	}
	return true
}

var _ = Describe("Node stores", func() {
	// Node state's stores having synced, with no unlaunched NodeClaim, implies what a List of the API server would
	// check: that cluster state holds every managed NodeClaim and every Node, and none of its NodeClaims is unlaunched.
	// So gating on the stores' sync, as State.RegisterControllers does, and on NodeClaimsLaunched, is at least as strong as that List
	// check. The stores start from sources that haven't synced, which the suite's informers, synced before any spec,
	// can't show.
	It("should be at least as strongly synced as the List check once its stores sync with no unlaunched NodeClaims", func() {
		r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a seeded source makes failures reproducible
		cloudProvider := cpfake.NewCloudProvider()
		for round := range 50 {
			func() {
				ctx, cancel := context.WithCancel(options.ToContext(context.Background(), test.Options()))
				defer cancel()
				var objs []client.Object
				for i := range r.IntN(20) {
					nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nodeclaim-%d", i)}})
					switch r.IntN(4) {
					case 0:
						nodeClaim.Status.ProviderID = ""
					case 1:
						// Another cloud provider's NodeClaim, which cluster state doesn't hold or wait on.
						nodeClaim.Spec.NodeClassRef = &v1.NodeClassReference{Group: "other.sh", Kind: "OtherNodeClass", Name: "default"}
					}
					objs = append(objs, nodeClaim)
					if nodeClaim.Status.ProviderID != "" && r.IntN(2) == 0 {
						objs = append(objs, test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}, ProviderID: nodeClaim.Status.ProviderID}))
					}
				}
				for i := range r.IntN(5) {
					objs = append(objs, test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("unmanaged-%d", i)}}))
				}
				kubeClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objs...).Build()
				s, srcs := unsyncedState(ctx, cloudProvider, objs...)
				Expect(s.NodeClaims.Synced() && s.Nodes.Synced()).To(BeFalse(), "round %d: node state is synced before its sources", round)
				startState(GinkgoT(), ctx, s, srcs)
				launched := clusterwide.NodeClaimsLaunched(s.Cluster.Reader)
				Expect(listSynced(ctx, kubeClient, cloudProvider, s)).To(Equal(launched),
					"round %d: synced stores with every NodeClaim launched = %t, but the List check = %t", round, launched, !launched)
			}()
		}
	})
	It("should link a Node to the NodeClaim its owner reference names once that NodeClaim appears, in the NodeClaim's own write", func() {
		ctx, cancel := context.WithCancel(options.ToContext(context.Background(), test.Options()))
		defer cancel()
		s, srcs := unsyncedState(ctx, cpfake.NewCloudProvider())
		startState(GinkgoT(), ctx, s, srcs)
		var linked []bool
		DeferCleanup(statetest.Notified(s.NodeClaims.Source(nil), func(r reconcile.Request) {
			if e, ok := s.NodeClaims.Get(r.Name, client.UnsafeDisableDeepCopy); ok {
				linked = append(linked, e.Derived.Linked.Node != nil)
			}
		}))
		owned := func(uid types.UID) *corev1.Node {
			n := test.Node(test.NodeOptions{ObjectMeta: metav1.ObjectMeta{Name: "n", UID: "n", ResourceVersion: map[types.UID]string{"first": "1", "second": "2"}[uid]}, ProviderID: "fake://p"})
			n.OwnerReferences = []metav1.OwnerReference{{APIVersion: "karpenter.sh/v1", Kind: "NodeClaim", Name: "nc", UID: uid}}
			return n
		}
		srcs.Put(owned("first"))
		nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: "nc", UID: "first", ResourceVersion: "1"}})
		nodeClaim.Status.ProviderID = "fake://p"
		srcs.Put(nodeClaim)
		Expect(linked).To(And(Not(BeEmpty()), HaveEach(true)), "the NodeClaim's first write, and each after, carries the Node that came before it")

		// Recreated under its name, the NodeClaim isn't the one the Node names, until the Node names it.
		srcs.Remove(nodeClaim)
		recreated := nodeClaim.DeepCopy()
		recreated.UID, recreated.ResourceVersion = "second", "2"
		linked = nil
		srcs.Put(recreated)
		Expect(linked).To(And(Not(BeEmpty()), HaveEach(false)), "the Node names the old UID")
		linked = nil
		srcs.Put(owned("second"))
		Expect(linked).To(Equal([]bool{true}), "the Node names the new UID")
	})
})

func heapInUse() float64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return float64(stats.HeapAlloc)
}

// BenchmarkPodStoreRetained reports the heap node state keeps for its pods beyond the informer's cache, which holds
// the pods either way, with every pod in the pod store, and with a filter that leaves out the pods that have finished
// (half of them here), the one filter worth considering: a finished pod uses nothing on its node.
func BenchmarkPodStoreRetained(b *testing.B) {
	const nodes, podsPerNode = 100, 50
	for _, filter := range []struct {
		name string
		opts []state.StoreOption
	}{
		{"none", nil},
		{"unfinished", []state.StoreOption{state.WithFilter(func(pod *corev1.Pod) bool {
			return pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
		})}},
	} {
		b.Run(fmt.Sprintf("filter=%s/pods=%d", filter.name, nodes*podsPerNode), func(b *testing.B) {
			cache := make([]*corev1.Pod, 0, nodes*podsPerNode)
			for n := range nodes {
				for i := range podsPerNode {
					pod := test.Pod(test.PodOptions{NodeName: fmt.Sprintf("node-%d", n), ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "wide", "tier": "web"}, Annotations: map[string]string{"note": "a pod of a wide deployment"},
					}})
					if i%2 == 0 {
						pod.Status.Phase = corev1.PodSucceeded
					}
					cache = append(cache, pod)
				}
			}
			var retained float64
			for b.Loop() {
				from := statetest.NewObjects()
				for _, pod := range cache {
					from.Hold(pod)
				}
				src := from.Source(&corev1.Pod{})
				before := heapInUse()
				pods := state.NewObjectStore[types.NamespacedName, *corev1.Pod, struct{}](src, state.NewGate(), filter.opts...)
				retained += heapInUse() - before
				runtime.KeepAlive(pods)
				runtime.KeepAlive(from)
			}
			b.ReportMetric(retained/float64(b.N), "retained-B/op")
			runtime.KeepAlive(cache)
		})
	}
}
