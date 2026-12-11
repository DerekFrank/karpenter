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

package cluster_test

import (
	"fmt"
	"slices"

	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"github.com/awslabs/operatorpkg/state/statetest"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// A Node registers, with kubelet, before the registration controller sets its NodeClaim owner reference. The provider
// contract is that it carries its karpenter.sh/nodepool label from kubelet registration: with the label, it's
// registering, and its NodeClaim's entry represents it; without, it's unmanaged until the owner reference lands. Either
// way the counts and the scheduler's node list converge once it does.
var _ = Describe("Registering window", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	BeforeEach(func() {
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Status: v1.NodeClaimStatus{
				Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("110")},
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("110")},
			},
		})
		Expect(node.OwnerReferences).To(BeEmpty(), "the Node registers before its owner reference is set")
	})
	apply := func(objs ...client.Object) {
		GinkgoHelper()
		ExpectApplied(ctx, env.Client, objs...)
	}
	// linkOwner sets the owner reference registration sets, as the registration controller does.
	linkOwner := func() {
		GinkgoHelper()
		node = nodeclaimutils.UpdateNodeOwnerReferences(ExpectExists(ctx, env.Client, nodeClaim), ExpectExists(ctx, env.Client, node))
		apply(node)
	}
	// counts are the counts a decision reads: the scheduler's node list and its NodeClaims, and the NodePool's. The
	// node count metric's window is metrics.node's "Cluster State Node Count" spec.
	type counts struct {
		Scheduler, SchedulerNodeClaims, Active, Launches int
	}
	// expectLinked expects the NodeClaim's node to link its Node, once the link settles.
	expectLinked := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			e, ok := cs.NodeClaims.Get(nodeClaim.Name)
			g.Expect(ok).To(BeTrue())
			n := clusternodeclaim.LinkedViewOfNodeClaim(e)
			g.Expect(n.Node()).ToNot(BeNil())
			g.Expect(n.Node().Name).To(Equal(node.Name))
		}).Should(Succeed())
	}
	countsNow := func() counts {
		GinkgoHelper()
		nodes := slices.Collect(nodeViews())
		c := counts{Scheduler: len(nodes)}
		for _, n := range nodes {
			if n.Managed() {
				c.SchedulerNodeClaims++
			}
		}
		c.Active = statetest.DerivedOf(cs.NodePools.Reader, nodePool.Name).NodeClaims.Active
		c.Launches = len(nodepool.LaunchedNodes(cs.NodeClaims.Reader, nodePool.Name))
		return c
	}

	It("should count a Node that registers with its NodePool label once, as its NodeClaim's node, before and after the owner reference lands", func() {
		apply(nodeClaim, node)
		window := counts{Scheduler: 1, SchedulerNodeClaims: 1, Active: 1, Launches: 1}
		Eventually(countsNow).Should(Equal(window), "counts in the window")
		n := clusternodeclaim.LinkedViewOfNodeClaim(ExpectNodeClaimEntryExists(cs, nodeClaim))
		Expect(n.Node()).To(BeNil(), "the NodeClaim's node links its Node before the owner reference lands")
		Expect(n.Managed()).To(BeTrue())

		linkOwner()
		Eventually(countsNow).Should(Equal(window), "counts once the owner reference landed")
		expectLinked()
	})
	It("should read a Node that registers without its NodePool label as unmanaged until the owner reference lands, then converge", func() {
		delete(node.Labels, v1.NodePoolLabelKey)
		apply(nodeClaim, node)
		// The scheduler can count the machine twice for a loop.
		window := counts{Scheduler: 2, SchedulerNodeClaims: 1, Active: 1, Launches: 1}
		Eventually(countsNow).Should(Equal(window), "counts in the window")
		Expect(ExpectNodeViewExists(cs, node).Managed()).To(BeFalse(), "the Node reads as unmanaged in the window")
		AddReportEntry("registering window without the NodePool label", fmt.Sprintf("%+v", window))

		linkOwner()
		Eventually(countsNow).Should(Equal(counts{Scheduler: 1, SchedulerNodeClaims: 1, Active: 1, Launches: 1}), "counts once the owner reference landed")
		expectLinked()
	})
	It("should count DaemonSet pods bound in the window on the Node, and on the NodeClaim's node once the owner reference lands", func() {
		daemonSet := test.DaemonSet()
		ExpectApplied(ctx, env.Client, daemonSet)
		apply(nodeClaim, node)
		var pods []*corev1.Pod
		for range 3 {
			pod := test.Pod(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
					APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "DaemonSet", Name: daemonSet.Name, UID: daemonSet.UID, Controller: new(true),
				}}},
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
			})
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			pods = append(pods, pod)
			apply(ExpectExists(ctx, env.Client, pod))
		}
		// seen is what the scheduler sees of the NodeClaim's node.
		type seen struct {
			Pods          int64
			PodCPU        string
			DaemonSetCPU  string
			AvailableCPU  string
			NodeEntryPods int
			NodeEntryCPU  string
			LinksNode     bool
		}
		see := func() seen {
			GinkgoHelper()
			n := clusternodeclaim.ViewOfNodeClaim(ExpectNodeClaimEntryExists(cs, nodeClaim), cs.Nodes.Reader)
			e, _ := cs.Nodes.Get(node.Name)
			requests, daemonSets, available := n.PodRequests(), n.DaemonSetRequests(), n.Available()
			return seen{
				Pods:          requests.Pods().Value(),
				PodCPU:        requests.Cpu().String(),
				DaemonSetCPU:  daemonSets.Cpu().String(),
				AvailableCPU:  available.Cpu().String(),
				NodeEntryPods: e.Derived.Usage.Pods,
				NodeEntryCPU:  e.Derived.Usage.Requests.Cpu().String(),
				LinksNode:     n.Node() != nil,
			}
		}
		// The pods count on the Node's entry in the window, and the NodeClaim's node reads none of them.
		Eventually(see).Should(Equal(seen{Pods: 0, PodCPU: "0", DaemonSetCPU: "0", AvailableCPU: "4", NodeEntryPods: 3, NodeEntryCPU: "300m"}), "what the scheduler sees in the window")
		window := see()
		AddReportEntry("daemonset pods in the registering window, before the owner reference", fmt.Sprintf("%+v", window))

		linkOwner()
		Eventually(see).Should(Equal(seen{Pods: 3, PodCPU: "300m", DaemonSetCPU: "300m", AvailableCPU: "3700m", NodeEntryPods: 3, NodeEntryCPU: "300m", LinksNode: true}),
			"what the scheduler sees once the owner reference landed")
		after := see()
		AddReportEntry("daemonset pods in the registering window, after the owner reference", fmt.Sprintf("%+v", after))
		ExpectDeleted(ctx, env.Client, daemonSet)
		for _, pod := range pods {
			ExpectDeleted(ctx, env.Client, pod)
		}
	})
})
