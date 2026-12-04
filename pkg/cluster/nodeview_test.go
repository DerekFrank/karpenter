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
	"maps"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Node model", func() {
	var s State
	BeforeEach(func() {
		s = newSuiteState(testContext())
	})
	nodeClaim := func(name, providerID string) *v1.NodeClaim {
		return test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1.NodePoolLabelKey: "default", "claim": "label"}},
			Status:     v1.NodeClaimStatus{ProviderID: providerID},
		})
	}
	unlaunched := func(name string) *v1.NodeClaim {
		nc := nodeClaim(name, "")
		nc.Status.ProviderID = ""
		return nc
	}
	// node is a Node with the NodePool label from kubelet registration, owned by owner if it's set.
	node := func(name, providerID, owner string, extra map[string]string) *corev1.Node {
		labels := map[string]string{v1.NodePoolLabelKey: "default", corev1.LabelInstanceTypeStable: "x", "node": "label"}
		maps.Copy(labels, extra)
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
			Spec:       corev1.NodeSpec{ProviderID: providerID},
		}
		if owner != "" {
			n.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: owner, UID: types.UID(owner)}}
		}
		return n
	}
	// plainNode is a Node with neither an owner reference nor the NodePool label.
	plainNode := func() *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "plain"}}
	}
	pod := func(name, nodeName, cpu string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "c", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
			}}}},
		}
	}
	entry := func(name string) NodeClaimEntry {
		GinkgoHelper()
		e, ok := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		Expect(ok).To(BeTrue())
		return e
	}
	unmanaged := func() []string {
		var names []string
		for name := range s.Nodes.Unmanaged() {
			names = append(names, name)
		}
		return names
	}

	It("should show a pod bound to a registered Node in its NodeClaim entry's usage", func() {
		apply(nodeClaim("nc", "fake://p1"))
		Expect(InFlight(entry("nc"))).To(BeTrue(), "a NodeClaim without a Node is in flight")
		apply(node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		e := entry("nc")
		Expect(e.Derived.Linked.Node).ToNot(BeNil())
		Expect(e.Derived.Linked.Node.Name).To(Equal("n1"))
		Expect(Registered(e)).To(BeTrue())
		Expect(e.Derived.Linked.Usage.Pods).To(BeZero())

		b := pod("b", "n1", "500m")
		apply(pod("a", "n1", "1"), b)
		e = entry("nc")
		Expect(e.Derived.Linked.Usage.Pods).To(Equal(2), "the pods bound to the Node, on its NodeClaim's entry")
		Expect(e.Derived.Linked.Usage.Requests.Cpu().String()).To(Equal("1500m"))
		requests := ViewOfNodeClaim(e).PodRequests()
		Expect(requests.Cpu().String()).To(Equal("1500m"))
		nodeEntry, _ := s.Nodes.Get("n1")
		Expect(nodeEntry.Derived.Usage.Pods).To(Equal(2), "the Node's own entry")

		remove(b)
		Expect(entry("nc").Derived.Linked.Usage.Pods).To(Equal(1), "once a pod leaves")

		// Without the owner reference, the Node is registering again and the NodeClaim is in flight.
		apply(node("n1", "fake://p1", "", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		e = entry("nc")
		Expect(e.Derived.Linked.Node).To(BeNil(), "the owner reference is gone")
		Expect(e.Derived.Linked.Usage.Pods).To(BeZero())
		Expect(InFlight(e)).To(BeTrue())

		n := node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		apply(n)
		Expect(entry("nc").Derived.Linked.Usage.Pods).To(Equal(1), "once the owner reference lands again")
		remove(n)
		e = entry("nc")
		Expect(e.Derived.Linked.Node).To(BeNil(), "the Node is gone")
		Expect(e.Derived.Linked.Usage).To(Equal(NodeUsage{}))
	})
	It("should wake LaunchedSource once the cluster's counts hold a change of NodeClaimsLaunched, and not otherwise", func() {
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		DeferCleanup(queue.ShutDown)
		ctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		var launched []bool
		woken := func() {
			for queue.Len() > 0 {
				req, _ := queue.Get()
				launched = append(launched, s.Cluster.NodeClaimsLaunched())
				queue.Done(req)
				queue.Forget(req)
			}
		}
		Expect(state.Wake(nil, s.Cluster.LaunchedSource()).Start(ctx, queue)).To(Succeed())
		woken()
		launched = nil

		apply(unlaunched("a"))
		woken()
		Expect(launched).To(Equal([]bool{false}), "a NodeClaim launching")
		apply(unlaunched("b"))
		woken()
		Expect(launched).To(Equal([]bool{false}), "woken by a second NodeClaim while one is already launching")
		apply(nodeClaim("a", "fake://p1"), nodeClaim("b", "fake://p2"))
		woken()
		Expect(launched).To(Equal([]bool{false, true}), "every NodeClaim launched, read by the pass it woke")
	})
	It("should link a Node only to the NodeClaim whose UID its owner reference names", func() {
		old := nodeClaim("nc", "fake://p1")
		apply(old)
		n := node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		n.OwnerReferences[0].UID = entry("nc").Object.UID
		apply(n)
		Expect(entry("nc").Derived.Linked.Node).ToNot(BeNil(), "the Node owned by the NodeClaim")

		// The NodeClaim is recreated under the same name; the Node left from the old one still names the old UID.
		remove(old)
		apply(nodeClaim("nc", "fake://p2"))
		e := entry("nc")
		Expect(e.Object.UID).ToNot(Equal(n.OwnerReferences[0].UID))
		Expect(e.Derived.Linked.Node).To(BeNil(), "the new NodeClaim got the old NodeClaim's Node")
		Expect(InFlight(e)).To(BeTrue())

		// A Node whose owner reference names the new UID links.
		n.OwnerReferences[0].UID = e.Object.UID
		apply(n)
		Expect(entry("nc").Derived.Linked.Node).ToNot(BeNil(), "the Node owned by the new NodeClaim")
	})
	It("should leave a registering Node out of Unmanaged, and read a Node with neither an owner nor the NodePool label as unmanaged", func() {
		apply(nodeClaim("nc", "fake://p1"), node("registering", "fake://p1", "", nil), plainNode())
		Expect(unmanaged()).To(ConsistOf("plain"))
		Expect(InFlight(entry("nc"))).To(BeTrue(), "the registering Node's NodeClaim counts it, in flight")

		// A plain Node a NodeClaim's owner reference comes to name is managed.
		owned := plainNode()
		owned.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: "other", UID: "other"}}
		apply(owned)
		Expect(unmanaged()).To(BeEmpty())
		plain := plainNode()
		apply(plain)
		Expect(unmanaged()).To(ConsistOf("plain"))
		remove(plain)
		Expect(unmanaged()).To(BeEmpty())
	})
	It("should read a node's labels as capacity quotas do", func() {
		nc := nodeClaim("nc", "fake://p1")
		for _, c := range []struct {
			name string
			node *corev1.Node
		}{
			{"in flight", nil},
			{"unregistered Node", node("n", "fake://p1", "nc", nil)},
			{"registered Node", node("n", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})},
		} {
			view := ViewOfNodeClaim(NodeClaimEntry{Object: nc, Derived: NodeClaimDerived{Linked: LinkedNode{Node: c.node}}})
			Expect(view.Labels()).To(Equal(nodeLabels(nc, c.node)), c.name)
		}
		Expect(ViewOfNodeClaim(NodeClaimEntry{Object: nc}).Labels()).To(HaveKey("claim"), "in flight, the NodeClaim's labels")
		registered := node("n", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		Expect(ViewOfNodeClaim(NodeClaimEntry{Object: nc, Derived: NodeClaimDerived{Linked: LinkedNode{Node: registered}}}).Labels()).To(HaveKey("node"), "registered, the Node's labels")
		plain := plainNode()
		plain.Labels = map[string]string{"unmanaged": "label"}
		Expect(ViewOfNode(NodeEntry{Object: plain}).Labels()).To(Equal(nodeLabels(nil, plain)), "an unmanaged Node")
	})
	It("should index the NodeClaims by providerID and the pods by their Node", func() {
		a := nodeClaim("a", "fake://p1")
		apply(a, unlaunched("b"))
		Expect(indexKeys(s.NodeClaimsByProviderID, "fake://p1")).To(ConsistOf("a"))
		apply(nodeClaim("b", "fake://p2"))
		Expect(indexKeys(s.NodeClaimsByProviderID, "fake://p2")).To(ConsistOf("b"), "once b launches")
		remove(a)
		Expect(indexKeys(s.NodeClaimsByProviderID, "fake://p1")).To(BeEmpty())

		apply(pod("x", "n1", "1"), pod("y", "n1", "1"), pod("z", "n2", "1"))
		names := func(pods []*corev1.Pod) []string {
			var out []string
			for _, p := range pods {
				out = append(out, p.Name)
			}
			return out
		}
		Expect(names(PodsOn(s.PodsByNode, "n1"))).To(ConsistOf("x", "y"))
		Expect(PodsOn(s.PodsByNode, "")).To(BeEmpty(), "a node in flight has no pods")
		held, _ := s.Pods.Get(types.NamespacedName{Namespace: "default", Name: "x"}, client.UnsafeDisableDeepCopy)
		for _, p := range PodsOn(s.PodsByNode, "n1") {
			Expect(p).ToNot(BeIdenticalTo(held.Object), "PodsOn copies")
		}
		// A pod's spec.nodeName is set once, so a pod moves to another Node as a new pod under its name.
		y := pod("y", "n1", "1")
		remove(y)
		apply(pod("y", "n2", "1"))
		Expect(names(PodsOn(s.PodsByNode, "n1"))).To(ConsistOf("x"))
		Expect(names(PodsOn(s.PodsByNode, "n2"))).To(ConsistOf("y", "z"))
	})
	It("should recompute a pod's volumes on its Node and NodeClaim once its PVC's driver resolves", func() {
		apply(nodeClaim("nc", "fake://p1"), node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		p := pod("a", "n1", "1")
		p.Spec.Volumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "claim"}}}}
		apply(p)
		pvc := types.NamespacedName{Namespace: "default", Name: "claim"}
		Expect(entry("nc").Derived.Linked.Usage.Volumes).To(Equal(map[volume]int{{PVC: pvc}: 1}), "the PVC before its driver resolves")
		// The PVC driver controller resolves the PVC's driver from its StorageClass, as here.
		sc := test.StorageClass(test.StorageClassOptions{Provisioner: new("csi")})
		claim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
			ObjectMeta:       metav1.ObjectMeta{Name: pvc.Name, Namespace: pvc.Namespace},
			StorageClassName: new(sc.Name),
		})
		apply(sc, claim)
		Expect(s.PVCs.Resolve(testContext(), env.Client, claim)).To(Succeed())
		Expect(entry("nc").Derived.Linked.Usage.Volumes).To(Equal(map[volume]int{{PVC: pvc, Driver: "csi"}: 1}), "on the NodeClaim once the driver resolves")
		n, _ := s.Nodes.Get("n1")
		Expect(n.Derived.Usage.Volumes).To(Equal(map[volume]int{{PVC: pvc, Driver: "csi"}: 1}), "on the Node")
		s.PVCs.Forget(pvc)
		Expect(entry("nc").Derived.Linked.Usage.Volumes).To(Equal(map[volume]int{{PVC: pvc}: 1}), "once the driver is forgotten")
	})
	// viewCount counts the nodes as the scheduler reads them: each launched NodeClaim's node, and each unmanaged Node.
	viewCount := func() int {
		n := 0
		for _, e := range s.NodeClaims.List(client.UnsafeDisableDeepCopy) {
			if Launched(e) {
				n++
			}
		}
		return n + len(unmanaged())
	}
	registeredNode := func(name, providerID, owner string) *corev1.Node {
		return node(name, providerID, owner, map[string]string{v1.NodeRegisteredLabelKey: "true"})
	}

	It("should link a Node to the NodeClaim its owner reference names, whatever its providerID", func() {
		apply(nodeClaim("nc", "fake://p1"), registeredNode("n1", "fake://other", "nc"))

		Expect(viewCount()).To(Equal(1))
		e := entry("nc")
		Expect(e.Derived.Linked.Node).ToNot(BeNil())
		Expect(e.Derived.Linked.Node.Name).To(Equal("n1"))
	})
	It("should not read an orphaned Node, with the NodePool label and no NodeClaim, as a node", func() {
		apply(node("n1", "fake://p1", "", nil))

		Expect(viewCount()).To(BeZero())
		Expect(s.NodePoolState.LaunchedNodes("default")).To(BeEmpty())
	})
	It("should read an unmanaged Node, with no owning NodeClaim and no NodePool label, as its own node", func() {
		plain := plainNode()
		plain.Spec.ProviderID = "fake://p2"
		apply(nodeClaim("nc", "fake://p1"), registeredNode("n1", "fake://p1", "nc"), plain)

		Expect(viewCount()).To(Equal(2))
		Expect(unmanaged()).To(ConsistOf("plain"))
		e, _ := s.Nodes.Get("plain")
		Expect(ViewOfNode(e).Managed()).To(BeFalse())
		Expect(ViewOfNode(e).NodeClaim()).To(BeNil())

		// Once a NodeClaim's owner reference names it, it's that NodeClaim's node. The providerID links nothing.
		apply(nodeClaim("claiming", "fake://p2"))
		Expect(viewCount()).To(Equal(3))
		owned := plainNode()
		owned.Spec.ProviderID = "fake://p2"
		owned.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: "claiming", UID: "claiming"}}
		apply(owned)
		Expect(viewCount()).To(Equal(2))
		Expect(entry("claiming").Derived.Linked.Node.Name).To(Equal("plain"))
	})
	It("should keep intent kept about a NodeClaim before its launch once it launches", func() {
		ctx := testContext()
		apply(unlaunched("nc"))
		Expect(viewCount()).To(BeZero())

		Expect(s.Deletion.Mark("nc")).To(Succeed())
		Expect(s.Nomination.Nominate(ctx, "nc")).To(Succeed())
		Expect(s.BufferPods.Replace(map[string]int{"nc": 2})).To(Succeed())

		apply(nodeClaim("nc", "fake://p1"), registeredNode("n1", "fake://p1", "nc"))

		Expect(viewCount()).To(Equal(1))
		e := entry("nc")
		Expect(Deleting(e)).To(BeTrue())
		Expect(Nominated(e, env.Clock.Now())).To(BeTrue())
		Expect(e.Intent.BufferPods.Value).To(Equal(2))
	})
	It("should count an initialized NodeClaim whose Node is missing as NotReady for disruption budgets", func() {
		nc := nodeClaim("nc", "fake://p1")
		nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
		n := registeredNode("n1", "fake://p1", "nc")
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		apply(nc, n)
		Expect(s.NodePoolState.Disruption("default")).To(Equal(NodePoolDisruption{Nodes: 1}))

		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
		apply(n)
		Expect(s.NodePoolState.Disruption("default")).To(Equal(NodePoolDisruption{Nodes: 1, NotReady: 1}))

		remove(n)
		Expect(s.NodePoolState.Disruption("default")).To(Equal(NodePoolDisruption{Nodes: 1, NotReady: 1}))

		// A disrupting NodeClaim counts as Disrupting, not NotReady.
		Expect(s.Deletion.Mark("nc")).To(Succeed())
		Expect(s.NodePoolState.Disruption("default")).To(Equal(NodePoolDisruption{Nodes: 1, Disrupting: 1}))
	})
	It("should drop the intent kept about a NodeClaim once it's gone", func() {
		nc := nodeClaim("nc", "fake://p1")
		apply(nc, registeredNode("n1", "fake://p1", "nc"))
		Expect(s.Deletion.Mark("nc")).To(Succeed())
		remove(nc)

		apply(nodeClaim("nc", "fake://p2"))
		Expect(viewCount()).To(Equal(1))
		Expect(Deleting(entry("nc"))).To(BeFalse())
	})
})

// indexKeys returns the keys of the entries idx lists under v.
func indexKeys[K comparable, O, D, I any, V comparable](idx *state.Index[K, O, D, I, V], v V) []K {
	var keys []K
	for k := range idx.List(v, client.UnsafeDisableDeepCopy) {
		keys = append(keys, k)
	}
	return keys
}
