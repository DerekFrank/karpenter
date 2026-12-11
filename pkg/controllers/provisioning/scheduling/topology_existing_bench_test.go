//go:build test_performance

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

package scheduling_test

import (
	"fmt"
	"runtime"
	"testing"

	"sigs.k8s.io/karpenter/pkg/cluster/lookup"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/awslabs/operatorpkg/state/statetest"

	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
)

// BenchmarkNewTopologyExistingNodes builds a topology over existing Nodes, each running pods a zone spread counts: it
// filters each existing Node by the spread's node filter, and counts the domain of each pod's Node, reading each Node's
// requirements.
func BenchmarkNewTopologyExistingNodes(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("nodes=%d/pods=10", n), func(b *testing.B) {
			ctx := benchCtx()
			cp := fake.NewCloudProvider()
			instanceTypes := fake.InstanceTypes(50)
			cp.SetInstanceTypes(instanceTypes)
			srcs := statetest.NewObjects()
			state := karpentercluster.New(ctx, &clock.RealClock{}, srcs.Client(karpentercluster.Kinds(ctx)...), cp)
			b.Cleanup(state.Close)
			labels := map[string]string{"app": "spread"}
			var objs []client.Object
			for i := range n {
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i), UID: types.UID(fmt.Sprintf("node-%d", i)), ResourceVersion: "1",
					Labels: map[string]string{corev1.LabelTopologyZone: fmt.Sprintf("test-zone-%d", i%3+1), corev1.LabelHostname: fmt.Sprintf("node-%d", i),
						corev1.LabelInstanceTypeStable: "m5.large", corev1.LabelArchStable: "amd64", corev1.LabelOSStable: "linux", "team": "a"}}}
				srcs.Put(node)
				objs = append(objs, node)
				for j := range 10 {
					pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d-%d", i, j), Namespace: "default", Labels: labels,
						UID: types.UID(fmt.Sprintf("pod-%d-%d", i, j)), ResourceVersion: "1"},
						Spec: corev1.PodSpec{NodeName: node.Name}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
					srcs.Put(pod)
					objs = append(objs, pod)
				}
			}
			kubeClient := fakecr.NewClientBuilder().WithObjects(objs...).Build()
			var views []nodeclaim.NodeView
			for _, e := range clusternode.UnmanagedNodes(state.Nodes.Reader, client.UnsafeDisableDeepCopy) {
				views = append(views, nodeclaim.ViewOfNode(e))
			}
			nodePools := benchNodePools(1)
			itsByNP := map[string][]*cloudprovider.InstanceType{nodePools[0].Name: instanceTypes}
			pods := test.UnschedulablePods(test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
					TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1, WhenUnsatisfiable: corev1.DoNotSchedule,
					LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
				}},
			}, 10)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := scheduling.NewTopology(ctx, lookup.New(kubeClient), state.Nodes.Reader, state.Pods.Reader, views, nodePools, itsByNP, pods); err != nil {
					b.Fatalf("creating topology: %s", err)
				}
			}
		})
	}
}

// BenchmarkNewTopologyNamespaces builds a topology over existing Nodes of 10 pods each, spread round-robin over the
// namespaces, each pod one of apps app labels of its namespace: the pending pods are 5 of each of groups apps in ns-0,
// which spread over zones by their app label, or, with allNamespaces, keep away by zone from their app's pods in every
// namespace (namespaceSelector: {}). Each group counts the pods it selects in O(the pods of its namespaces), whatever
// the Nodes.
func BenchmarkNewTopologyNamespaces(b *testing.B) {
	for _, c := range []struct {
		name                    string
		nodes, namespaces, apps int
		groups                  int
		allNamespaces           bool
	}{
		{name: "spread/ns=1/groups=20", nodes: 1000, namespaces: 1, apps: 500, groups: 20},
		{name: "spread/ns=1/groups=20", nodes: 5000, namespaces: 1, apps: 500, groups: 20},
		{name: "spread/ns=50/groups=20", nodes: 1000, namespaces: 50, apps: 20, groups: 20},
		{name: "spread/ns=50/groups=20", nodes: 5000, namespaces: 50, apps: 20, groups: 20},
		{name: "spread/ns=1000/groups=5", nodes: 5000, namespaces: 1000, apps: 5, groups: 5},
		{name: "allns-anti/ns=50/groups=1", nodes: 1000, namespaces: 50, apps: 20, groups: 1, allNamespaces: true},
		{name: "allns-anti/ns=50/groups=1", nodes: 5000, namespaces: 50, apps: 20, groups: 1, allNamespaces: true},
		{name: "allns-anti/ns=200/groups=1", nodes: 5000, namespaces: 200, apps: 5, groups: 1, allNamespaces: true},
	} {
		b.Run(fmt.Sprintf("%s/nodes=%d", c.name, c.nodes), func(b *testing.B) {
			ctx := benchCtx()
			cp := fake.NewCloudProvider()
			instanceTypes := fake.InstanceTypes(50)
			cp.SetInstanceTypes(instanceTypes)
			srcs := statetest.NewObjects()
			state := karpentercluster.New(ctx, &clock.RealClock{}, srcs.Client(karpentercluster.Kinds(ctx)...), cp)
			b.Cleanup(state.Close)
			var namespaces []client.Object
			for i := range c.namespaces {
				namespaces = append(namespaces, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ns-%d", i), Labels: map[string]string{"team": "a"}}})
			}
			kubeClient := fakecr.NewClientBuilder().WithObjects(namespaces...).Build()
			pod := 0
			for i := range c.nodes {
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i), UID: types.UID(fmt.Sprintf("node-%d", i)), ResourceVersion: "1",
					Labels: map[string]string{corev1.LabelTopologyZone: fmt.Sprintf("test-zone-%d", i%3+1), corev1.LabelHostname: fmt.Sprintf("node-%d", i),
						corev1.LabelInstanceTypeStable: "m5.large", corev1.LabelArchStable: "amd64", corev1.LabelOSStable: "linux", "team": "a"}}}
				srcs.Put(node)
				for j := range 10 {
					ns, app := pod%c.namespaces, (pod/c.namespaces)%c.apps
					pod++
					srcs.Put(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d-%d", i, j), Namespace: fmt.Sprintf("ns-%d", ns),
						Labels: map[string]string{"app": fmt.Sprintf("app-%d", app)}, UID: types.UID(fmt.Sprintf("pod-%d-%d", i, j)), ResourceVersion: "1"},
						Spec: corev1.PodSpec{NodeName: node.Name}, Status: corev1.PodStatus{Phase: corev1.PodRunning}})
				}
			}
			var views []nodeclaim.NodeView
			for _, e := range clusternode.UnmanagedNodes(state.Nodes.Reader, client.UnsafeDisableDeepCopy) {
				views = append(views, nodeclaim.ViewOfNode(e))
			}
			nodePools := benchNodePools(1)
			nodePools[0].Spec.Template.Spec.Taints = nil
			itsByNP := map[string][]*cloudprovider.InstanceType{nodePools[0].Name: instanceTypes}
			var pending []*corev1.Pod
			for g := range c.groups {
				labels := map[string]string{"app": fmt.Sprintf("app-%d", g)}
				opts := test.PodOptions{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-0", Labels: labels}}
				if !c.allNamespaces {
					opts.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
						TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1, WhenUnsatisfiable: corev1.DoNotSchedule,
						LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
					}}
				}
				for _, p := range test.UnschedulablePods(opts, 5) {
					if c.allNamespaces {
						p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
								TopologyKey: corev1.LabelTopologyZone, LabelSelector: &metav1.LabelSelector{MatchLabels: labels},
								NamespaceSelector: &metav1.LabelSelector{},
							}}}}
					}
					pending = append(pending, p)
				}
			}
			runtime.GC()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := scheduling.NewTopology(ctx, lookup.New(kubeClient), state.Nodes.Reader, state.Pods.Reader, views, nodePools, itsByNP, pending); err != nil {
					b.Fatalf("creating topology: %s", err)
				}
			}
		})
	}
}
