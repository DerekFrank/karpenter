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

package node

import (
	"context"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/cluster/repair"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
)

func TestNode(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Node")
}

var _ = ginkgo.Describe("Contributions", func() {
	ginkgo.It("should keep the contribution laws for the node counts", func() {
		for _, b := range []Counts{{}, {Nodes: 3, Unhealthy: 1}} {
			statetest.ExpectContribution(ginkgo.GinkgoT(), b, Count{nodes: 1}, Count{nodes: 1, unhealthy: 1})
		}
	})
	ginkgo.It("should compare a Node's repair matches by the policies they match", func() {
		matcher := testMatcher()
		kernel, other := badNode("a", "Kernel"), badNode("a", "Other")
		value := func(n *corev1.Node) state.Value[[]repair.Match] {
			return state.Value[[]repair.Match]{V: matcher.Match(n)}
		}
		// A slice has no Equal, so its Value compares by reflection: the same policies match equal, and others don't.
		Expect(value(kernel).Equal(value(kernel))).To(BeTrue())
		Expect(value(kernel).Equal(value(other))).To(BeFalse())
	})
	ginkgo.It("should keep the contribution laws for a DaemonSet's requests", func() {
		requests := func(cpu string, dra bool) daemonRequests {
			return daemonRequests{requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourcePods: resource.MustParse("1")}, dra: dra}
		}
		equal := func(a, b *DaemonOverhead) bool { return a.Equal(b) }
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), equal, nil, requests("1", false), requests("2", true))
		base := requests("3", false).Update(requests("1", true).Update(nil, daemonRequests{}), daemonRequests{})
		statetest.ExpectContributionWith(ginkgo.GinkgoT(), equal, base, requests("1", true), requests("2", false))
		all, withoutDRA := base.For(false), base.For(true)
		Expect(all.Pods().Value()).To(Equal(int64(2)), "two DaemonSets' pods")
		Expect(withoutDRA.Cpu().String()).To(Equal("3"), "without the DRA DaemonSet's")
		var none *DaemonOverhead
		zero := none.For(false)
		Expect(zero.Pods().Value()).To(BeZero(), "no DaemonSet: zero pods")
	})
	ginkgo.It("should keep the contribution laws for pod contributions", func() {
		newPod := func(name, cpu string, opts ...func(*corev1.Pod)) *corev1.Pod {
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: corev1.PodSpec{NodeName: "n", Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
				}}}},
			}
			for _, opt := range opts {
				opt(p)
			}
			return p
		}
		withPVC := func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "claim"}}}}
		}
		withHostPort := func(p *corev1.Pod) {
			p.Spec.Containers[0].Ports = []corev1.ContainerPort{{HostPort: 80, Protocol: corev1.ProtocolTCP}}
		}
		daemonSet := func(p *corev1.Pod) {
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "ds", UID: "ds", Controller: new(true)}}
		}
		terminating := func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{Time: time.Unix(10, 0)} }
		antiAffinity := func(p *corev1.Pod) {
			p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "a"}},
			}}}}
		}
		of := podContributionOf(options.ToContext(context.Background(), test.Options()))
		contribution := func(p *corev1.Pod) podContribution { return of(client.ObjectKeyFromObject(p), pod.Entry{Object: p}) }
		other := contribution(newPod("other", "1", withPVC, withHostPort, antiAffinity)).Update(Usage{CSIDrivers: []storagev1.CSINodeDriver{{Name: "a"}}}, podContribution{})
		for _, base := range []Usage{{}, other} {
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), nodeUsageEqual, base, contribution(newPod("a", "1")), contribution(newPod("a", "2", withPVC)))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), nodeUsageEqual, base, contribution(newPod("a", "2", withPVC, withHostPort)), contribution(newPod("a", "1", terminating)))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), nodeUsageEqual, base, contribution(newPod("a", "1")), contribution(newPod("a", "1", daemonSet)))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), nodeUsageEqual, base, contribution(newPod("a", "1", antiAffinity, withHostPort)), contribution(newPod("a", "2", antiAffinity)))
			statetest.ExpectContributionWith(ginkgo.GinkgoT(), nodeUsageEqual, base, contribution(newPod("a", "1", antiAffinity)), contribution(newPod("a", "1")))
		}
	})
})

// badNode is a Node whose BadNode condition is False for reason.
func badNode(name, reason string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
		{Type: "BadNode", Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: metav1.NewTime(time.Unix(10, 0))},
	}}}
}

// nodeUsageEqual compares a Node's usage as its readers do: a resource at zero is the resource absent, and host port
// usage compares by what it holds, an empty usage being none.
func nodeUsageEqual(x, y Usage) bool {
	usage := func(l corev1.ResourceList) corev1.ResourceList {
		return lo.OmitBy(l, func(_ corev1.ResourceName, q resource.Quantity) bool { return q.IsZero() })
	}
	same := func(a, b corev1.ResourceList) bool { return equality.Semantic.DeepEqual(usage(a), usage(b)) }
	hostPorts := func(h *scheduling.HostPortUsage) *scheduling.HostPortUsage {
		return lo.Ternary(h == nil, scheduling.NewHostPortUsage(), h)
	}
	return x.Pods == y.Pods && x.Terminating == y.Terminating && x.DoNotDisrupt == y.DoNotDisrupt && x.DisruptionCost == y.DisruptionCost &&
		same(x.Requests, y.Requests) && same(x.Limits, y.Limits) && same(x.DaemonSetRequests, y.DaemonSetRequests) &&
		same(x.DaemonSetLimits, y.DaemonSetLimits) && reflect.DeepEqual(hostPorts(x.HostPorts), hostPorts(y.HostPorts)) &&
		maps.Equal(x.Volumes, y.Volumes) && maps.Equal(x.AntiAffinityPods, y.AntiAffinityPods) &&
		equality.Semantic.DeepEqual(x.CSIDrivers, y.CSIDrivers)
}

// testMatcher returns a matcher of one policy: a Node whose BadNode condition is False needs replacing.
func testMatcher() *repair.PolicyMatcher {
	ginkgo.GinkgoHelper()
	cloudProvider := fake.NewCloudProvider()
	cloudProvider.RepairPolicy = []cloudprovider.RepairPolicy{
		{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, Action: cloudprovider.ReplaceNode},
		{ConditionType: "BadNode", ConditionStatus: corev1.ConditionFalse, ReasonRegex: "^Kernel$", Action: cloudprovider.ReplaceNode},
	}
	ctx := options.ToContext(context.Background(), test.Options(test.OptionsFields{FeatureGates: test.FeatureGates{NodeRepair: new(true)}}))
	matcher, err := repair.NewPolicyMatcher(ctx, cloudProvider)
	Expect(err).ToNot(HaveOccurred())
	Expect(matcher).ToNot(BeNil())
	return matcher
}
