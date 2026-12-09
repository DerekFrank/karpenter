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

package disruption_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/virtualpods"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/dynamicresources/deviceallocation"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	pkgscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

// consolidationFixture is a cluster of n full nodes of one instance type, each running podsPerNode pods spread by zone,
// and nDaemonSets DaemonSets, over cluster state fed from statetest sources and a fake client, so that no candidate
// consolidates: every candidate a pass evaluates costs a simulation.
type consolidationFixture struct {
	ctx         context.Context
	cs          karpentercluster.State
	consolidate disruption.Method
	candidates  []*disruption.Candidate
	budgets     map[string]int
}

func newConsolidationFixture(b *testing.B, n, podsPerNode, nDaemonSets int, multi bool) *consolidationFixture {
	ctx := options.ToContext(context.Background(), test.Options())
	clk := clocktesting.NewFakeClock(time.Now())
	cp := fake.NewCloudProvider()
	offering := func(zone string) cloudprovider.Offering {
		return cloudprovider.Offering{
			Requirements: pkgscheduling.NewLabelRequirements(map[string]string{corev1.LabelTopologyZone: zone, v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand}),
			Price:        1, Available: true,
		}
	}
	it := fake.NewInstanceType("bench-4x", fake.WithOfferings(offering("test-zone-1"), offering("test-zone-2"), offering("test-zone-3")),
		fake.WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("16Gi"), corev1.ResourcePods: resource.MustParse("110")}))
	cp.SetInstanceTypes(cloudprovider.InstanceTypes{it})

	srcs := statetest.NewObjects()
	cs := karpentercluster.New(ctx, clk, srcs.Client(karpentercluster.Kinds(ctx)...), cp)
	b.Cleanup(cs.Close)
	var rv int
	version := func(obj client.Object) client.Object { rv++; obj.SetResourceVersion(strconv.Itoa(rv)); return obj }
	var objs []client.Object
	put := func(obj client.Object) { version(obj); srcs.Put(obj); objs = append(objs, obj) }

	nodeClass := test.NodeClaim().Spec.NodeClassRef
	put(&v1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: nodeClass.Name, Generation: 1}})
	nodePool := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: "bench"}, Spec: v1.NodePoolSpec{Disruption: v1.Disruption{
		ConsolidationPolicy: v1.ConsolidationPolicyWhenEmptyOrUnderutilized, ConsolidateAfter: v1.MustParseNillableDuration("0s"),
		Budgets: []v1.Budget{{Nodes: "100%"}},
	}}})
	put(nodePool)
	e, _ := nodeclass.Get(cs.NodeClasses, *nodeClass)
	// No instance type feed runs on the bench's State, so it publishes the instance types through the feed's holds.
	var published, attempted []*nodeclass.GenerationHolds
	for _, k := range cs.NodeClasses.Kinds() {
		published = append(published, nodeclass.Fields.Published.Holds(k.Store))
		attempted = append(attempted, nodeclass.Fields.Attempted.Holds(k.Store))
	}
	publisher := instancetype.NewPublisher(cs.InstanceTypes, nodeclass.NewFeed(cs.NodeClasses, published, attempted))
	if err := publisher.Publish(*nodeClass, &e, cloudprovider.InstanceTypeSet{Items: cloudprovider.InstanceTypes{it}, ObservedGeneration: 1}); err != nil {
		b.Fatal(err)
	}
	for d := range nDaemonSets {
		put(&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ds-%d", d), Namespace: "default", UID: types.UID(fmt.Sprintf("ds-%d", d))},
			Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers:  []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m")}}}},
				Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
			}}}})
	}
	labels := map[string]string{"app": "spread"}
	capacity := it.Capacity
	for i := range n {
		zone := fmt.Sprintf("test-zone-%d", i%3+1)
		nodeLabels := map[string]string{v1.NodePoolLabelKey: nodePool.Name, corev1.LabelInstanceTypeStable: it.Name, corev1.LabelTopologyZone: zone,
			v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand, v1.NodeInitializedLabelKey: "true", v1.NodeRegisteredLabelKey: "true",
			corev1.LabelHostname: fmt.Sprintf("node-%d", i), v1.NodeClassLabelKey(nodeClass.GroupKind()): nodeClass.Name}
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nc-%d", i), UID: types.UID(fmt.Sprintf("nc-%d", i)), Labels: nodeLabels,
				CreationTimestamp: metav1.NewTime(clk.Now().Add(-time.Hour))},
			Spec:   v1.NodeClaimSpec{NodeClassRef: nodeClass},
			Status: v1.NodeClaimStatus{ProviderID: fmt.Sprintf("fake://%d", i), NodeName: fmt.Sprintf("node-%d", i), Capacity: capacity, Allocatable: capacity},
		}
		for _, c := range []string{v1.ConditionTypeLaunched, v1.ConditionTypeRegistered, v1.ConditionTypeInitialized, v1.ConditionTypeConsolidatable} {
			nc.StatusConditions().SetTrue(c)
		}
		node := nodeclaimutils.UpdateNodeOwnerReferences(nc, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: nc.Status.NodeName, UID: types.UID(nc.Status.NodeName), Labels: nodeLabels},
			Spec:       corev1.NodeSpec{ProviderID: nc.Status.ProviderID},
			Status:     corev1.NodeStatus{Capacity: capacity, Allocatable: capacity, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		})
		put(nc)
		put(node)
		for j := range podsPerNode {
			put(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d-%d", i, j), Namespace: "default", UID: types.UID(fmt.Sprintf("pod-%d-%d", i, j)), Labels: labels,
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs", Controller: lo.ToPtr(true)}}},
				Spec: corev1.PodSpec{NodeName: node.Name,
					Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse(fmt.Sprintf("%dm", 3600/podsPerNode))}}}},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{TopologyKey: corev1.LabelTopologyZone, MaxSkew: 1,
						WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: &metav1.LabelSelector{MatchLabels: labels}}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}},
			})
		}
	}
	// The fake client serves what cluster state doesn't follow: the NodePools the methods list, PDBs, namespaces and
	// services. Every object is in it, as the API server holds them.
	kubeClient := fakecr.NewClientBuilder().WithObjects(lo.Map(objs, func(o client.Object, _ int) client.Object {
		o = o.DeepCopyObject().(client.Object)
		o.SetResourceVersion("")
		return o
	})...).WithStatusSubresource(&v1.NodeClaim{}, &v1.NodePool{}).Build()
	recorder := events.NewRecorder(&record.FakeRecorder{})
	prov := provisioning.NewProvisioner(kubeClient, recorder, cp, cs.NodeClaims, cs.Nodes.Reader, cs.Pods, cs.Cluster.Reader, cs.DaemonSets.Reader,
		cs.InstanceTypes, cs.NodePools, cs.CapacityQuotas, clk, deviceallocation.NewController(kubeClient),
		virtualpods.NewVirtualPodCache(kubeClient), nil)
	queue := disruption.NewQueue(kubeClient, recorder, cs.NodeClaims, cs.NodePools, clk, prov, cs.Replicas, disruption.NewDriftBackoff(clk, cs.NodePools.Reader))
	// The provisioner and the queue claim the holds they write in Register, on a manager that's never started, as the
	// operator registers them before it starts its manager. Nothing serves the manager's config: it never connects.
	m, err := controllerruntime.NewManager(&rest.Config{Host: "http://127.0.0.1:0"}, controllerruntime.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: lo.ToPtr(true)},
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := prov.Register(ctx, m); err != nil {
		b.Fatal(err)
	}
	if err := queue.Register(ctx, m); err != nil {
		b.Fatal(err)
	}
	c := disruption.MakeConsolidation(clk, cs.NodeClaims, cs.Nodes, cs.Pods.Reader, cs.InstanceTypes, cs.NodePools, kubeClient, prov, cp, recorder, queue)
	var method disruption.Method
	if multi {
		method = disruption.NewMultiNodeConsolidation(c)
	} else {
		method = disruption.NewSingleNodeConsolidation(c)
	}
	candidates, err := disruption.GetCandidates(ctx, cs.NodeClaims, cs.Pods.Reader, cs.InstanceTypes, cs.NodePools, kubeClient, recorder, clk, cp, method.ShouldDisrupt, method.Class(), queue)
	if err != nil {
		b.Fatal(err)
	}
	if len(candidates) != n {
		b.Fatalf("%d candidates of %d nodes", len(candidates), n)
	}
	return &consolidationFixture{ctx: ctx, cs: cs, consolidate: method, candidates: candidates, budgets: map[string]int{nodePool.Name: n}}
}

// simulations returns how many scheduling simulations have run: each builds one topology.
func simulations(b *testing.B) uint64 {
	families, err := crmetrics.Registry.Gather()
	if err != nil {
		b.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "karpenter_scheduler_topology_build_duration_seconds" {
			var count uint64
			for _, m := range f.GetMetric() {
				count += m.GetHistogram().GetSampleCount()
			}
			return count
		}
	}
	return 0
}

// BenchmarkConsolidation runs one disruption pass of single-node or multi-node consolidation over a cluster of full
// nodes, none of which consolidates, so a pass simulates every candidate it evaluates. Single-node consolidation
// evaluates the first candidates of the pass, as many as fit in its timeout at today's simulation cost would be most
// of the cluster; the benchmark caps them so a pass at 5k nodes stays measurable, and reports the time per simulation,
// which is what pre-caching changes. Multi-node consolidation binary-searches its first candidates.
func BenchmarkConsolidation(b *testing.B) {
	for _, method := range []string{"single", "multi"} {
		for _, n := range []int{1000, 5000} {
			b.Run(fmt.Sprintf("method=%s/nodes=%d", method, n), func(b *testing.B) {
				f := newConsolidationFixture(b, n, 10, 5, method == "multi")
				candidates := f.candidates
				if method == "single" {
					candidates = candidates[:20]
				}
				before := simulations(b)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					cmds, err := f.consolidate.ComputeCommands(f.ctx, f.budgets, candidates...)
					if err != nil {
						b.Fatal(err)
					}
					if len(cmds) != 0 {
						b.Fatalf("consolidated %d commands; the fixture's nodes are full", len(cmds))
					}
				}
				b.StopTimer()
				sims := float64(simulations(b)-before) / float64(b.N)
				b.ReportMetric(sims, "sims/pass")
				if sims > 0 {
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/sims/1e6, "ms/sim")
				}
			})
		}
	}
}
