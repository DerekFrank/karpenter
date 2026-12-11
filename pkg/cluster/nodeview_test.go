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

	"sigs.k8s.io/karpenter/pkg/cluster/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/lookup"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	clusterpvc "sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/scheduling"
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
	// node is a Node with the NodePool label from kubelet registration, owned by owner if it's set: the NodeClaim the API
	// server holds under that name, by its UID, or no UID for one it doesn't hold, which a spec doesn't apply.
	node := func(name, providerID, owner string, extra map[string]string) *corev1.Node {
		labels := map[string]string{v1.NodePoolLabelKey: "default", corev1.LabelInstanceTypeStable: "x", "node": "label"}
		maps.Copy(labels, extra)
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
			Spec:       corev1.NodeSpec{ProviderID: providerID},
		}
		if owner != "" {
			owning := &v1.NodeClaim{}
			Expect(client.IgnoreNotFound(env.Client.Get(context.Background(), client.ObjectKey{Name: owner}, owning))).To(Succeed())
			n.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: owner, UID: owning.UID}}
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
	entry := func(name string) nodeclaim.Entry {
		GinkgoHelper()
		e, ok := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		Expect(ok).To(BeTrue())
		return e
	}
	// linkedUsage is the usage on the entry of the Node the NodeClaim's entry links, and none without one.
	linkedUsage := func(e nodeclaim.Entry) clusternode.Usage {
		n, _ := nodeclaim.LinkedNodeEntry(e, s.Nodes.Reader)
		return n.Derived.Usage
	}
	// entryOf is entry through g, for a check inside Eventually.
	entryOf := func(g Gomega, name string) nodeclaim.Entry {
		e, ok := s.NodeClaims.Get(name, client.UnsafeDisableDeepCopy)
		g.Expect(ok).To(BeTrue())
		return e
	}
	unmanaged := func() []string {
		var names []string
		for name := range clusternode.UnmanagedNodes(s.Nodes.Reader) {
			names = append(names, name)
		}
		return names
	}

	It("should show a pod bound to a registered Node in its NodeClaim entry's usage", func() {
		apply(nodeClaim("nc", "fake://p1"))
		Expect(nodeclaim.InFlight(entry("nc"))).To(BeTrue(), "a NodeClaim without a Node is in flight")
		apply(node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		Eventually(func(g Gomega) {
			e := entryOf(g, "nc")
			g.Expect(e.Derived.Linked.Node).ToNot(BeNil())
			g.Expect(e.Derived.Linked.Node.Name).To(Equal("n1"))
			g.Expect(nodeclaim.Registered(e)).To(BeTrue())
			g.Expect(linkedUsage(e).Pods).To(BeZero())
		}).Should(Succeed())

		b := pod("b", "n1", "500m")
		apply(pod("a", "n1", "1"), b)
		Eventually(func(g Gomega) {
			e := entryOf(g, "nc")
			g.Expect(linkedUsage(e).Pods).To(Equal(2), "the pods bound to the Node, on its NodeClaim's entry")
			u := linkedUsage(e)
			g.Expect(u.Requests.Cpu().String()).To(Equal("1500m"))
			requests := nodeclaim.ViewOfNodeClaim(e, s.Nodes.Reader).PodRequests()
			g.Expect(requests.Cpu().String()).To(Equal("1500m"))
			nodeEntry, _ := s.Nodes.Get("n1")
			g.Expect(nodeEntry.Derived.Usage.Pods).To(Equal(2), "the Node's own entry")
		}).Should(Succeed())

		remove(b)
		Eventually(func(g Gomega) {
			g.Expect(linkedUsage(entryOf(g, "nc")).Pods).To(Equal(1), "once a pod leaves")
		}).Should(Succeed())

		// Without the owner reference, the Node is registering again and the NodeClaim is in flight.
		apply(node("n1", "fake://p1", "", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		Eventually(func(g Gomega) {
			e := entryOf(g, "nc")
			g.Expect(e.Derived.Linked.Node).To(BeNil(), "the owner reference is gone")
			g.Expect(linkedUsage(e).Pods).To(BeZero())
			g.Expect(nodeclaim.InFlight(e)).To(BeTrue())
		}).Should(Succeed())

		n := node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		apply(n)
		Eventually(func(g Gomega) {
			g.Expect(linkedUsage(entryOf(g, "nc")).Pods).To(Equal(1), "once the owner reference lands again")
		}).Should(Succeed())
		remove(n)
		Eventually(func(g Gomega) {
			e := entryOf(g, "nc")
			g.Expect(e.Derived.Linked.Node).To(BeNil(), "the Node is gone")
			g.Expect(linkedUsage(e)).To(Equal(clusternode.Usage{}))
		}).Should(Succeed())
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
				launched = append(launched, cluster.NodeClaimsLaunched(s.Cluster.Reader))
				queue.Done(req)
				queue.Forget(req)
			}
		}
		Expect(state.Wake(nil, cluster.LaunchedSource(s.Cluster.Reader)).Start(ctx, queue)).To(Succeed())
		woken()
		launched = nil

		// wakes drains the queue and returns what each pass woken so far read.
		wakes := func() []bool {
			woken()
			return launched
		}
		apply(unlaunched("a"))
		Eventually(wakes).Should(Equal([]bool{false}), "a NodeClaim launching")
		apply(unlaunched("b"))
		Eventually(wakes).Should(Equal([]bool{false}), "woken by a second NodeClaim while one is already launching")
		apply(nodeClaim("a", "fake://p1"), nodeClaim("b", "fake://p2"))
		Eventually(wakes).Should(Equal([]bool{false, true}), "every NodeClaim launched, read by the pass it woke")
	})
	It("should link a Node only to the NodeClaim whose UID its owner reference names", func() {
		old := nodeClaim("nc", "fake://p1")
		apply(old)
		n := node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		n.OwnerReferences[0].UID = entry("nc").Object.UID
		apply(n)
		Eventually(func(g Gomega) {
			g.Expect(entryOf(g, "nc").Derived.Linked.Node).ToNot(BeNil(), "the Node owned by the NodeClaim")
		}).Should(Succeed())

		// The NodeClaim is recreated under the same name; the Node left from the old one still names the old UID.
		remove(old)
		apply(nodeClaim("nc", "fake://p2"))
		e := entry("nc")
		Expect(e.Object.UID).ToNot(Equal(n.OwnerReferences[0].UID))
		Eventually(func(g Gomega) {
			recreated := entryOf(g, "nc")
			g.Expect(recreated.Derived.Linked.Node).To(BeNil(), "the new NodeClaim got the old NodeClaim's Node")
			g.Expect(nodeclaim.InFlight(recreated)).To(BeTrue())
		}).Should(Succeed())

		// A Node whose owner reference names the new UID links.
		n.OwnerReferences[0].UID = e.Object.UID
		apply(n)
		Eventually(func(g Gomega) {
			g.Expect(entryOf(g, "nc").Derived.Linked.Node).ToNot(BeNil(), "the Node owned by the new NodeClaim")
		}).Should(Succeed())
	})
	It("should leave a registering Node out of Unmanaged, and read a Node with neither an owner nor the NodePool label as unmanaged", func() {
		apply(nodeClaim("nc", "fake://p1"), node("registering", "fake://p1", "", nil), plainNode())
		Eventually(unmanaged).Should(ConsistOf("plain"))
		Eventually(func(g Gomega) {
			g.Expect(nodeclaim.InFlight(entryOf(g, "nc"))).To(BeTrue(), "the registering Node's NodeClaim counts it, in flight")
		}).Should(Succeed())

		// A plain Node a NodeClaim's owner reference comes to name is managed.
		owned := plainNode()
		owned.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: "other", UID: "other"}}
		apply(owned)
		Eventually(unmanaged).Should(BeEmpty())
		plain := plainNode()
		apply(plain)
		Eventually(unmanaged).Should(ConsistOf("plain"))
		remove(plain)
		Eventually(unmanaged).Should(BeEmpty())
	})
	It("should read a node's labels as capacity quotas do", func() {
		nc := nodeClaim("nc", "fake://p1")
		for _, c := range []struct {
			name       string
			node       *corev1.Node
			registered bool
		}{
			{"in flight", nil, false},
			{"unregistered Node", node("n", "fake://p1", "nc", nil), false},
			{"registered Node", node("n", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}), true},
		} {
			view := nodeclaim.LinkedViewOfNodeClaim(nodeclaim.Entry{Object: nc, Derived: nodeclaim.Derived{Linked: nodeclaim.LinkedNode{Node: c.node}}})
			want := nc.Labels
			if c.registered {
				want = c.node.Labels
			}
			Expect(view.Labels()).To(Equal(want), c.name)
		}
		Expect(nodeclaim.LinkedViewOfNodeClaim(nodeclaim.Entry{Object: nc}).Labels()).To(HaveKey("claim"), "in flight, the NodeClaim's labels")
		registered := node("n", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		Expect(nodeclaim.LinkedViewOfNodeClaim(nodeclaim.Entry{Object: nc, Derived: nodeclaim.Derived{Linked: nodeclaim.LinkedNode{Node: registered}}}).Labels()).To(HaveKey("node"), "registered, the Node's labels")
		plain := plainNode()
		plain.Labels = map[string]string{"unmanaged": "label"}
		Expect(nodeclaim.ViewOfNode(clusternode.Entry{Object: plain}).Labels()).To(Equal(plain.Labels), "an unmanaged Node")
	})
	It("should derive a Node's requirements from its labels, recomputed when the Node changes and not when pods bind to it", func() {
		apply(nodeClaim("nc", "fake://p1"))
		apply(node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		var before scheduling.SharedRequirements
		Eventually(func(g Gomega) {
			e, ok := s.Nodes.Get("n1")
			g.Expect(ok).To(BeTrue())
			g.Expect(e.Derived.Requirements.Keys().UnsortedList()).To(ContainElements("node", v1.NodeRegisteredLabelKey))
			before = e.Derived.Requirements
			g.Expect(entryOf(g, "nc").Derived.Linked.Requirements.Same(before)).To(BeTrue(), "the NodeClaim's entry carries the Node's requirements")
		}).Should(Succeed())
		apply(pod("a", "n1", "1"))
		Eventually(func(g Gomega) { g.Expect(linkedUsage(entryOf(g, "nc")).Pods).To(Equal(1)) }).Should(Succeed())
		e, _ := s.Nodes.Get("n1")
		Expect(e.Derived.Requirements.Same(before)).To(BeTrue(), "recomputed as a pod bound to the Node")

		apply(node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true", "team": "a"}))
		Eventually(func(g Gomega) {
			e, _ := s.Nodes.Get("n1")
			g.Expect(e.Derived.Requirements.Has("team")).To(BeTrue())
			g.Expect(nodeclaim.LinkedViewOfNodeClaim(entryOf(g, "nc")).Requirements().Has("team")).To(BeTrue(), "the view reads the relabeled Node's requirements")
		}).Should(Succeed())
	})
	It("should read a node's requirements from its NodeClaim's until its Node registers, and complete from then", func() {
		nc := nodeClaim("nc", "fake://p1")
		nc.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"z1", "z2"}}}
		unregistered := node("n", "fake://p1", "", nil)
		registered := node("n", "fake://p1", "", map[string]string{v1.NodeRegisteredLabelKey: "true"})
		shared := scheduling.Share(scheduling.NewLabelRequirements(registered.Labels))
		for _, c := range []struct {
			name     string
			node     *corev1.Node
			complete bool
		}{
			{"in flight", nil, false},
			{"unregistered Node", unregistered, false},
			{"registered Node", registered, true},
		} {
			view := nodeclaim.LinkedViewOfNodeClaim(nodeclaim.Entry{Object: nc, Derived: nodeclaim.Derived{Linked: nodeclaim.LinkedNode{Node: c.node, Requirements: shared}}})
			Expect(view.Complete()).To(Equal(c.complete), c.name)
			if c.complete {
				Expect(view.Requirements().Same(shared)).To(BeTrue(), "%s: the Node's derived requirements", c.name)
			} else {
				Expect(view.Requirements().Keys().UnsortedList()).To(ConsistOf(corev1.LabelTopologyZone), "%s: the NodeClaim's requirements", c.name)
			}
		}
		plain := plainNode()
		plainShared := scheduling.Share(scheduling.NewLabelRequirements(map[string]string{"unmanaged": "label"}))
		view := nodeclaim.ViewOfNode(clusternode.Entry{Object: plain, Derived: clusternode.Derived{Requirements: plainShared}})
		Expect(view.Complete()).To(BeTrue(), "an unmanaged Node")
		Expect(view.Requirements().Same(plainShared)).To(BeTrue(), "an unmanaged Node's derived requirements")
		clone := view.Requirements().Clone()
		clone.Add(scheduling.NewRequirement("unmanaged", corev1.NodeSelectorOpIn, "other"))
		clone.Get("unmanaged").Insert("more")
		Expect(plainShared.Equal(scheduling.Share(scheduling.NewLabelRequirements(map[string]string{"unmanaged": "label"})))).To(BeTrue(), "a change to a clone changed the shared requirements")
	})
	It("should index the NodeClaims by providerID and the pods by their Node", func() {
		a := nodeClaim("a", "fake://p1")
		byProviderID := func(providerID string) func() []string {
			return func() []string {
				return statetest.Keys(nodeclaim.ByProviderID.List(s.NodeClaims.Reader, providerID, client.UnsafeDisableDeepCopy))
			}
		}
		apply(a, unlaunched("b"))
		Eventually(byProviderID("fake://p1")).Should(ConsistOf("a"))
		apply(nodeClaim("b", "fake://p2"))
		Eventually(byProviderID("fake://p2")).Should(ConsistOf("b"), "once b launches")
		remove(a)
		Eventually(byProviderID("fake://p1")).Should(BeEmpty())

		apply(pod("x", "n1", "1"), pod("y", "n1", "1"), pod("z", "n2", "1"))
		names := func(pods []*corev1.Pod) []string {
			var out []string
			for _, p := range pods {
				out = append(out, p.Name)
			}
			return out
		}
		on := func(nodeName string) func() []string {
			return func() []string { return names(clusterpod.BoundTo(s.Pods.Reader, nodeName)) }
		}
		Eventually(on("n1")).Should(ConsistOf("x", "y"))
		Expect(clusterpod.BoundTo(s.Pods.Reader, "")).To(BeEmpty(), "a node in flight has no pods")
		held, _ := s.Pods.Get(types.NamespacedName{Namespace: "default", Name: "x"}, client.UnsafeDisableDeepCopy)
		for _, p := range clusterpod.BoundTo(s.Pods.Reader, "n1") {
			Expect(p).ToNot(BeIdenticalTo(held.Object), "BoundTo copies")
		}
		// A pod's spec.nodeName is set once, so a pod moves to another Node as a new pod under its name.
		y := pod("y", "n1", "1")
		remove(y)
		apply(pod("y", "n2", "1"))
		Eventually(on("n1")).Should(ConsistOf("x"))
		Eventually(on("n2")).Should(ConsistOf("y", "z"))
	})
	It("should recompute a pod's volumes on its Node and NodeClaim once its PVC's driver resolves", func() {
		apply(nodeClaim("nc", "fake://p1"))
		apply(node("n1", "fake://p1", "nc", map[string]string{v1.NodeRegisteredLabelKey: "true"}))
		p := pod("a", "n1", "1")
		p.Spec.Volumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "claim"}}}}
		apply(p)
		pvc := types.NamespacedName{Namespace: "default", Name: "claim"}
		Eventually(func(g Gomega) {
			g.Expect(linkedUsage(entryOf(g, "nc")).Volumes).To(Equal(map[clusternode.Volume]int{{PVC: pvc}: 1}), "the PVC before its driver resolves")
		}).Should(Succeed())
		// The PVC driver controller resolves the PVC's driver from its StorageClass, as here.
		sc := test.StorageClass(test.StorageClassOptions{Provisioner: new("csi")})
		claim := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
			ObjectMeta:       metav1.ObjectMeta{Name: pvc.Name, Namespace: pvc.Namespace},
			StorageClassName: new(sc.Name),
		})
		apply(sc, claim)
		driver, err := lookup.ResolveDriver(testContext(), env.Client, nil, "", claim, sc.Name)
		Expect(err).ToNot(HaveOccurred())
		s.PVCs.Feed(pvc, clusterpvc.Driver{Driver: driver, Resolved: true})
		Expect(linkedUsage(entry("nc")).Volumes).To(Equal(map[clusternode.Volume]int{{PVC: pvc, Driver: "csi"}: 1}), "on the NodeClaim once the driver resolves")
		n, _ := s.Nodes.Get("n1")
		Expect(n.Derived.Usage.Volumes).To(Equal(map[clusternode.Volume]int{{PVC: pvc, Driver: "csi"}: 1}), "on the Node")
		s.PVCs.Feed(pvc, clusterpvc.Driver{})
		Expect(linkedUsage(entry("nc")).Volumes).To(Equal(map[clusternode.Volume]int{{PVC: pvc}: 1}), "once the driver is dropped")
	})
	// viewCount counts the nodes as the scheduler reads them: each launched NodeClaim's node, and each unmanaged Node.
	viewCount := func() int {
		n := 0
		for _, e := range s.NodeClaims.List(client.UnsafeDisableDeepCopy) {
			if nodeclaim.Launched(e) {
				n++
			}
		}
		return n + len(unmanaged())
	}
	registeredNode := func(name, providerID, owner string) *corev1.Node {
		return node(name, providerID, owner, map[string]string{v1.NodeRegisteredLabelKey: "true"})
	}

	It("should link a Node to the NodeClaim its owner reference names, whatever its providerID", func() {
		apply(nodeClaim("nc", "fake://p1"))
		apply(registeredNode("n1", "fake://other", "nc"))

		Eventually(viewCount).Should(Equal(1))
		Eventually(func(g Gomega) {
			e := entryOf(g, "nc")
			g.Expect(e.Derived.Linked.Node).ToNot(BeNil())
			g.Expect(e.Derived.Linked.Node.Name).To(Equal("n1"))
		}).Should(Succeed())
	})
	It("should not read an orphaned Node, with the NodePool label and no NodeClaim, as a node", func() {
		apply(node("n1", "fake://p1", "", nil))

		Eventually(viewCount).Should(BeZero())
		Eventually(func() []nodeclaim.Entry { return nodepool.LaunchedNodes(s.NodeClaims.Reader, "default") }).Should(BeEmpty())
	})
	It("should read an unmanaged Node, with no owning NodeClaim and no NodePool label, as its own node", func() {
		plain := plainNode()
		plain.Spec.ProviderID = "fake://p2"
		apply(nodeClaim("nc", "fake://p1"))
		apply(registeredNode("n1", "fake://p1", "nc"), plain)

		Eventually(viewCount).Should(Equal(2))
		Eventually(unmanaged).Should(ConsistOf("plain"))
		e, _ := s.Nodes.Get("plain")
		Expect(nodeclaim.ViewOfNode(e).Managed()).To(BeFalse())
		Expect(nodeclaim.ViewOfNode(e).NodeClaim()).To(BeNil())

		// Once a NodeClaim's owner reference names it, it's that NodeClaim's node. The providerID links nothing.
		apply(nodeClaim("claiming", "fake://p2"))
		Eventually(viewCount).Should(Equal(3))
		owned := plainNode()
		owned.Spec.ProviderID = "fake://p2"
		owned.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: "claiming", UID: entry("claiming").Object.UID}}
		apply(owned)
		Eventually(viewCount).Should(Equal(2))
		Eventually(func(g Gomega) {
			linked := entryOf(g, "claiming").Derived.Linked.Node
			g.Expect(linked).ToNot(BeNil())
			g.Expect(linked.Name).To(Equal("plain"))
		}).Should(Succeed())
	})
	It("should keep the holds on a NodeClaim made before its launch once it launches", func() {
		ctx := testContext()
		apply(unlaunched("nc"), unlaunched("marked"))
		Eventually(viewCount).Should(BeZero())

		// A deletion mark and a nomination refuse each other, so each is kept on its own NodeClaim.
		markForDeletion(s, "marked")
		nominate(s, ctx, "nc")
		BufferPods(s).Replace(map[string]int{"nc": 2})

		apply(nodeClaim("nc", "fake://p1"), registeredNode("n1", "fake://p1", "nc"),
			nodeClaim("marked", "fake://p2"), registeredNode("n2", "fake://p2", "marked"))

		Eventually(viewCount).Should(Equal(2))
		e := entry("nc")
		Expect(nodeclaim.Nominated(e)).To(BeTrue())
		Expect(nodeclaim.BufferPodsOf(e)).To(Equal(2))
		Expect(nodeclaim.LinkedViewOfNodeClaim(entry("marked")).Deleting()).To(BeTrue())
	})
	It("should count an initialized NodeClaim whose Node is missing as NotReady for disruption budgets", func() {
		nc := nodeClaim("nc", "fake://p1")
		nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
		disruption := func() nodepool.Disruption { return statetest.DerivedOf(s.NodePools.Reader, "default").Disruption }
		apply(nc)
		n := registeredNode("n1", "fake://p1", "nc")
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		apply(n)
		Eventually(disruption).Should(Equal(nodepool.Disruption{Nodes: 1}))

		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
		apply(n)
		Eventually(disruption).Should(Equal(nodepool.Disruption{Nodes: 1, NotReady: 1}))

		remove(n)
		Eventually(disruption).Should(Equal(nodepool.Disruption{Nodes: 1, NotReady: 1}))

		// A disrupting NodeClaim counts as Disrupting, not NotReady.
		markForDeletion(s, "nc")
		Expect(statetest.DerivedOf(s.NodePools.Reader, "default").Disruption).To(Equal(nodepool.Disruption{Nodes: 1, Disrupting: 1}))
	})
	It("should end the holds on a NodeClaim once it's gone", func() {
		nc := nodeClaim("nc", "fake://p1")
		apply(nc)
		apply(registeredNode("n1", "fake://p1", "nc"))
		markForDeletion(s, "nc")
		remove(nc)

		apply(nodeClaim("nc", "fake://p2"))
		Eventually(viewCount).Should(Equal(1))
		Eventually(func(g Gomega) {
			g.Expect(nodeclaim.LinkedViewOfNodeClaim(entryOf(g, "nc")).Deleting()).To(BeFalse())
		}).Should(Succeed())
	})
})

var _ = Describe("NodeView Managed and Deleting", func() {
	owned := []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: "nc", UID: "uid"}}
	labeled := map[string]string{v1.NodePoolLabelKey: "default"}
	now := metav1.Now()
	deleting := &now
	DescribeTable("should be managed exactly when the Node isn't unmanaged, and deleting by its own timestamp only while unmanaged",
		func(owners []metav1.OwnerReference, labels map[string]string) {
			for _, deletion := range []*metav1.Time{nil, deleting} {
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Labels: labels, OwnerReferences: owners, DeletionTimestamp: deletion}}
				v := nodeclaim.ViewOfNode(clusternode.Entry{Object: node})
				Expect(v.Managed()).To(Equal(!clusternode.Unmanaged(node)))
				Expect(v.Deleting()).To(Equal(clusternode.Unmanaged(node) && deletion != nil), "a managed node's deletion follows its NodeClaim")
			}
		},
		Entry("with neither an owner reference nor a NodePool label", nil, nil),
		Entry("with a NodePool label alone, registering", nil, labeled),
		Entry("with an owner reference alone", owned, nil),
		Entry("with both", owned, labeled),
	)
})
