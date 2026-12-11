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

// The cluster state benchmarks of pkg/controllers/state's cluster_compare_test.go, ported to the stores: a snapshot is
// the scheduler's existing capacity, NodeClaims.List and Nodes.Unmanaged without a copy, as NodeViews.

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusternodeclaim "sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state/statetest"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	fakecp "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	nodeclaimutils "sigs.k8s.io/karpenter/pkg/utils/nodeclaim"
)

type storeFixture struct {
	cs         karpentercluster.State
	srcs       *statetest.Objects
	nodeClaims []*v1.NodeClaim
	nodes      []*corev1.Node
	pods       [][]*corev1.Pod
	rv         atomic.Uint64
}

func (f *storeFixture) version(obj client.Object) {
	obj.SetResourceVersion(strconv.FormatUint(f.rv.Add(1), 10))
}

// newStoreFixture builds numNodes NodeClaims and Nodes with podsPerNode pods each. Each Node carries its NodeClaim's
// owner reference, as registered Nodes do.
func newStoreFixture(numNodes, podsPerNode int) *storeFixture {
	return newStoreFixtureWith(&options.Options{BatchMaxDuration: 10 * time.Second}, numNodes, podsPerNode)
}

// newStoreFixtureWith builds the fixture newStoreFixture does, with cluster state built under opts.
func newStoreFixtureWith(opts *options.Options, numNodes, podsPerNode int) *storeFixture {
	f := &storeFixture{}
	for i := range numNodes {
		providerID := fmt.Sprintf("fake://%d", i)
		labels := map[string]string{
			v1.NodePoolLabelKey:            fmt.Sprintf("pool-%d", i%10),
			"team":                         "a", // its NodePool's template label, which price gives each NodePool
			corev1.LabelInstanceTypeStable: "m5.large",
			corev1.LabelTopologyZone:       "test-zone-1",
			v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
			v1.NodeInitializedLabelKey:     "true",
			v1.NodeRegisteredLabelKey:      "true",
		}
		capacity := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("64Gi"), corev1.ResourcePods: resource.MustParse("110")}
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nc-%d", i), UID: types.UID(fmt.Sprintf("nc-uid-%d", i)), Labels: labels},
			Spec:       v1.NodeClaimSpec{NodeClassRef: test.NodeClaim().Spec.NodeClassRef},
			Status:     v1.NodeClaimStatus{ProviderID: providerID, NodeName: fmt.Sprintf("node-%d", i), Capacity: capacity, Allocatable: capacity},
		}
		nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
		nc.StatusConditions().SetTrue(v1.ConditionTypeRegistered)
		nc.StatusConditions().SetTrue(v1.ConditionTypeInitialized)
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i), UID: types.UID(fmt.Sprintf("node-uid-%d", i)), Labels: labels},
			Spec:       corev1.NodeSpec{ProviderID: providerID},
			Status:     corev1.NodeStatus{Capacity: capacity, Allocatable: capacity, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		node = nodeclaimutils.UpdateNodeOwnerReferences(nc, node)
		f.version(nc)
		f.version(node)
		f.nodeClaims = append(f.nodeClaims, nc)
		f.nodes = append(f.nodes, node)
		var pods []*corev1.Pod
		for j := range podsPerNode {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d-%d", i, j), Namespace: "default", UID: types.UID(fmt.Sprintf("pod-uid-%d-%d", i, j))},
				Spec: corev1.PodSpec{NodeName: node.Name, Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
				}}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			f.version(pod)
			pods = append(pods, pod)
		}
		f.pods = append(f.pods, pods)
	}
	ctx := options.ToContext(context.Background(), opts)
	f.srcs = statetest.NewObjects()
	f.cs = karpentercluster.New(ctx, clock.NewFakeClock(time.Now()), f.srcs.Client(karpentercluster.Kinds(ctx)...), fakecp.NewCloudProvider())
	return f
}

func (f *storeFixture) ingest() {
	for i := range f.nodes {
		f.srcs.Put(f.nodeClaims[i])
		f.srcs.Put(f.nodes[i])
		for _, pod := range f.pods[i] {
			f.srcs.Put(pod)
		}
	}
}

// snapshot is the scheduler's existing capacity: each launched NodeClaim's node that isn't deleting, and each unmanaged
// Node, read without a copy.
func (f *storeFixture) snapshot() []clusternodeclaim.NodeView {
	var nodes []clusternodeclaim.NodeView
	for _, e := range f.cs.NodeClaims.List(client.UnsafeDisableDeepCopy) {
		if clusternodeclaim.Launched(e) && !clusternodeclaim.ViewOfNodeClaim(e).Deleting() {
			nodes = append(nodes, clusternodeclaim.ViewOfNodeClaim(e))
		}
	}
	for _, e := range clusternode.UnmanagedNodes(f.cs.Nodes.Reader, client.UnsafeDisableDeepCopy) {
		nodes = append(nodes, clusternodeclaim.ViewOfNode(e))
	}
	return nodes
}

// BenchmarkClusterIngest feeds every NodeClaim, Node and pod to cluster state and takes the first snapshot, which is
// when cluster state is ready to schedule against.
func BenchmarkClusterIngest(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("nodes=%d/pods=30", n), func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				f := newStoreFixture(n, 30)
				b.StartTimer()
				f.ingest()
				_ = f.snapshot()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n*31)/1e3, "µs/event")
		})
	}
}

// BenchmarkClusterPodChurn replaces a pod, as one deleted and recreated on its node.
func BenchmarkClusterPodChurn(b *testing.B) {
	f := newStoreFixture(1000, 30)
	f.ingest()
	b.ResetTimer()
	for i := range b.N {
		pod := f.pods[i%len(f.pods)][i%30]
		f.srcs.Remove(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name}})
		next := pod.DeepCopy()
		f.version(next)
		f.srcs.Put(next)
	}
}

// BenchmarkClusterPodChurnPriced replaces a pod, as BenchmarkClusterPodChurn does, with the NodeClaims' instance types
// published, so that each NodeClaim is priced: at its offering, and with overlay, at a NodeOverlay's price adjustment
// of the offering, conditioned on the NodePool, so that each NodeClaim's cost also reads its NodePool.
func BenchmarkClusterPodChurnPriced(b *testing.B) {
	for _, overlay := range []bool{false, true} {
		b.Run(fmt.Sprintf("overlays=%d", lo.Ternary(overlay, 1, 0)), func(b *testing.B) {
			opts := &options.Options{BatchMaxDuration: 10 * time.Second, FeatureGates: options.FeatureGates{NodeOverlay: overlay}}
			f := newStoreFixtureWith(opts, 1000, 30)
			f.price(b, overlay)
			f.ingest()
			e, _ := f.cs.NodeClaims.Get(f.nodeClaims[0].Name, client.UnsafeDisableDeepCopy)
			if want := lo.Ternary(overlay, 2.0, 1.0); e.Derived.Cost != want {
				b.Fatalf("NodeClaim cost = %v, want %v", e.Derived.Cost, want)
			}
			b.ResetTimer()
			for i := range b.N {
				pod := f.pods[i%len(f.pods)][i%30]
				f.srcs.Remove(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name}})
				next := pod.DeepCopy()
				f.version(next)
				f.srcs.Put(next)
			}
		})
	}
}

// price publishes, as the instance type feed does, the fixture's NodeClaims' instance type for their NodeClass, with
// an on-demand offering in their zone at 1, and the NodePools, each labeled team=a, as their NodeClaims are. With
// overlay, it publishes a NodeOverlay's +1 price adjustment of that offering for a NodeClaim labeled team=a, evaluated
// at the published generation, as the NodeOverlay evaluation does.
func (f *storeFixture) price(b *testing.B, overlay bool) {
	ref := *test.NodeClaim().Spec.NodeClassRef
	f.srcs.Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	for i := range 10 {
		np := test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%d", i)}})
		np.Spec.Template.Labels = map[string]string{"team": "a"}
		f.version(np)
		f.srcs.Put(np)
	}
	offering := cloudprovider.Offering{
		Requirements: scheduling.NewLabelRequirements(map[string]string{corev1.LabelTopologyZone: "test-zone-1", v1.CapacityTypeLabelKey: v1.CapacityTypeOnDemand}),
		Price:        1, Available: true, Compatible: true,
	}
	it := fakecp.NewInstanceType("m5.large", fakecp.WithOfferings(offering))
	e, _ := nodeclass.Get(f.cs.NodeClasses, ref)
	if err := karpentercluster.Publisher(f.cs).Publish(ref, &e, cloudprovider.InstanceTypeSet{Items: cloudprovider.InstanceTypes{it}, ObservedGeneration: 1}); err != nil {
		b.Fatal(err)
	}
	if !overlay {
		return
	}
	key := instancetype.OfferingKeyOf(instancetype.Key{NodeClass: ref, Name: it.Name}, it.Offerings[0])
	f.cs.Adjustments.Publish(nil, map[instancetype.OfferingKey]instancetype.PriceOverlays{key: {{
		Overlay: "bench", Weight: 10, Condition: scheduling.NewLabelRequirements(map[string]string{"team": "a"}), Price: "+1",
	}}})
	karpentercluster.Evaluations(f.cs).Record(map[v1.NodeClassReference]int64{ref: 1})
}

// benchConditionUpdate returns the pod with a changed condition, the most common pod update, which can't change usage.
func benchConditionUpdate(pod *corev1.Pod, i int) *corev1.Pod {
	pod = pod.DeepCopy()
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastProbeTime: metav1.NewTime(time.Unix(int64(i), 0))}}
	return pod
}

// benchResize returns the pod resized in place to a cpu request that alternates with i, an update that changes usage.
func benchResize(pod *corev1.Pod, i int) *corev1.Pod {
	pod = pod.DeepCopy()
	pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%dm", 100+100*(i%2))),
		corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	return pod
}

// BenchmarkClusterPodChurnThenSnapshot updates one pod on every node between snapshots: its conditions, which can't
// change the node's usage, or its requests, which change every node's usage, and so every NodeClaim's entry.
func BenchmarkClusterPodChurnThenSnapshot(b *testing.B) {
	for _, update := range []struct {
		name string
		fn   func(*corev1.Pod, int) *corev1.Pod
	}{{"conditions", benchConditionUpdate}, {"resize", benchResize}} {
		b.Run(update.name, func(b *testing.B) {
			f := newStoreFixture(1000, 30)
			f.ingest()
			b.ResetTimer()
			for i := range b.N {
				for n := range f.pods {
					pod := update.fn(f.pods[n][i%30], i)
					f.version(pod)
					f.srcs.Put(pod)
				}
				_ = f.snapshot()
			}
		})
	}
}

// BenchmarkClusterSnapshot takes the scheduler's existing capacity, where DeepCopyNodes did before.
func BenchmarkClusterSnapshot(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("nodes=%d/pods=30", n), func(b *testing.B) {
			f := newStoreFixture(n, 30)
			f.ingest()
			_ = f.snapshot()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if got := len(f.snapshot()); got != n {
					b.Fatalf("got %d nodes", got)
				}
			}
		})
	}
}

// BenchmarkClusterSnapshotUnderChurn runs a disruption-style reader taking snapshots while writers update pods'
// conditions, and reports the reader's p99 and the writers' throughput.
func BenchmarkClusterSnapshotUnderChurn(b *testing.B) {
	f := newStoreFixture(2000, 30)
	f.ingest()
	var stop atomic.Bool
	var writes atomic.Int64
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; !stop.Load(); i += 8 {
				pod := benchConditionUpdate(f.pods[i%len(f.pods)][i%30], i)
				f.version(pod)
				f.srcs.Put(pod)
				writes.Add(1)
			}
		})
	}
	var reads []time.Duration
	start := time.Now()
	b.ResetTimer()
	for range b.N {
		s := time.Now()
		_ = f.snapshot()
		reads = append(reads, time.Since(s))
	}
	b.StopTimer()
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()
	slices.Sort(reads)
	b.ReportMetric(float64(reads[len(reads)*99/100].Microseconds()), "p99-snapshot-µs")
	b.ReportMetric(float64(writes.Load())/elapsed.Seconds(), "pod-writes/s")
}

// BenchmarkClusterNodeUpdate updates one Node at a time with a new heartbeat, the most common Node update, which changes
// no usage, as pkg/controllers/state's BenchmarkClusterNodeUpdate does.
func BenchmarkClusterNodeUpdate(b *testing.B) {
	f := newStoreFixture(1000, 30)
	f.ingest()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		node := f.nodes[i%len(f.nodes)].DeepCopy()
		node.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(time.Unix(int64(i), 0))
		f.version(node)
		f.srcs.Put(node)
	}
}

// BenchmarkClusterNodeClaimChurn updates one NodeClaim's status at a time: its Drifted condition, which changes its
// NodePool's drifted count, or its last pod event time, which changes no derived field.
func BenchmarkClusterNodeClaimChurn(b *testing.B) {
	for _, update := range []struct {
		name string
		fn   func(*v1.NodeClaim, int) *v1.NodeClaim
	}{{"drifted", func(nc *v1.NodeClaim, i int) *v1.NodeClaim {
		nc = nc.DeepCopy()
		if i%2 == 0 {
			nc.StatusConditions().SetTrue(v1.ConditionTypeDrifted)
		} else {
			_ = nc.StatusConditions().Clear(v1.ConditionTypeDrifted)
		}
		return nc
	}}, {"podevent", func(nc *v1.NodeClaim, i int) *v1.NodeClaim {
		nc = nc.DeepCopy()
		nc.Status.LastPodEventTime = metav1.NewTime(time.Unix(int64(i), 0))
		return nc
	}}} {
		b.Run(update.name, func(b *testing.B) {
			f := newStoreFixture(1000, 30)
			f.ingest()
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				n := i % len(f.nodeClaims)
				nc := update.fn(f.nodeClaims[n], i/len(f.nodeClaims))
				f.version(nc)
				f.srcs.Put(nc)
			}
		})
	}
}

// BenchmarkNodeClaimsList lists 5000 NodeClaims, copying each object, as a reader that writes them does, and without a
// copy, as a hot read that only reads does.
func BenchmarkNodeClaimsList(b *testing.B) {
	f := newStoreFixture(5000, 0)
	f.ingest()
	for _, c := range []struct {
		name string
		opts []client.ListOption
	}{{"copy", nil}, {"UnsafeDisableDeepCopy", []client.ListOption{client.UnsafeDisableDeepCopy}}} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				n := 0
				for range f.cs.NodeClaims.List(c.opts...) {
					n++
				}
				if n != 5000 {
					b.Fatalf("got %d NodeClaims", n)
				}
			}
		})
	}
}

// BenchmarkClusterNodeClaimInFlightLaunch creates an in-flight NodeClaim whose requirements name 600 instance types,
// patches its status, and removes it, among 450 other in-flight NodeClaims naming the same instance types, as a
// scale-out's parallel creates do.
func BenchmarkClusterNodeClaimInFlightLaunch(b *testing.B) {
	names := make([]string, 600)
	for i := range names {
		names[i] = fmt.Sprintf("instance-type-%d", i)
	}
	inFlight := func(i int) *v1.NodeClaim {
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("in-flight-%d", i), UID: types.UID(fmt.Sprintf("in-flight-uid-%d", i)),
				Labels: map[string]string{v1.NodePoolLabelKey: fmt.Sprintf("pool-%d", i%10)}},
			Spec: v1.NodeClaimSpec{NodeClassRef: test.NodeClaim().Spec.NodeClassRef, Requirements: []v1.NodeSelectorRequirementWithMinValues{
				{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(names)},
			}},
		}
		return nc
	}
	f := newStoreFixture(0, 0)
	f.ingest()
	for i := range 450 {
		nc := inFlight(i)
		f.version(nc)
		f.srcs.Put(nc)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		nc := inFlight(450 + i)
		f.version(nc)
		f.srcs.Put(nc)
		nc = nc.DeepCopy()
		nc.StatusConditions().SetTrue(v1.ConditionTypeLaunched)
		f.version(nc)
		f.srcs.Put(nc)
		f.srcs.Remove(nc)
	}
}

// BenchmarkPodsBoundTo reads the pods bound to a Node through PodsByNode, copying each, as a disruption candidate's
// validation does: 30 pods, whose keys an index holds in a slice, and 100, which it holds in a persistent set.
func BenchmarkPodsBoundTo(b *testing.B) {
	for _, pods := range []int{30, 100} {
		b.Run(fmt.Sprintf("pods=%d", pods), func(b *testing.B) {
			f := newStoreFixture(100, pods)
			f.ingest()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if got := len(clusterpod.BoundTo(f.cs.Pods.Reader, f.nodes[i%len(f.nodes)].Name)); got != pods {
					b.Fatalf("got %d pods, want %d", got, pods)
				}
				i++
			}
		})
	}
}

// BenchmarkClusterPodResize changes a bound pod's cpu request, an update that moves its Node's usage, where every pod
// of the Node has required anti-affinity or a host port, or neither: a pod's update writes the Node's anti-affinity
// pods in O(log n) of them, and copies its host ports or volumes only when they move.
func BenchmarkClusterPodResize(b *testing.B) {
	for _, kind := range []string{"plain", "anti", "hostport"} {
		for _, ppn := range []int{10, 50} {
			b.Run(fmt.Sprintf("%s/nodes=1000/ppn=%d", kind, ppn), func(b *testing.B) {
				f := newStoreFixture(1000, ppn)
				defer f.cs.Close()
				for i := range f.pods {
					for j, pod := range f.pods[i] {
						switch kind {
						case "anti":
							pod.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
								TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": pod.Name}},
							}}}}
						case "hostport":
							pod.Spec.Containers[0].Ports = []corev1.ContainerPort{{HostPort: int32(10000 + j), ContainerPort: 80, Protocol: corev1.ProtocolTCP}}
						}
					}
				}
				f.ingest()
				runtime.GC()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					n, j := i%len(f.pods), (i/len(f.pods))%ppn
					pod := f.pods[n][j].DeepCopy()
					pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
						corev1.ResourceCPU: *resource.NewMilliQuantity(int64(100+100*(i%2)), resource.DecimalSI), corev1.ResourceMemory: resource.MustParse("128Mi")}
					f.version(pod)
					f.pods[n][j] = pod
					f.srcs.Put(pod)
				}
			})
		}
	}
}

// BenchmarkProvisionablePods copies the 100 pods that wait for the provisioner among the bound ones, as each
// provisioning pass does (provisionablePods): O(pending), whatever the pods bound.
func BenchmarkProvisionablePods(b *testing.B) {
	for _, sz := range []struct{ nodes, pods int }{{1000, 10}, {1000, 50}, {5000, 10}} {
		b.Run(fmt.Sprintf("nodes=%d/ppn=%d", sz.nodes, sz.pods), func(b *testing.B) {
			f := newStoreFixture(sz.nodes, sz.pods)
			defer f.cs.Close()
			f.ingest()
			for i := range 100 {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pending-%d", i), Namespace: "default"},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c"}}}, Status: corev1.PodStatus{Phase: corev1.PodPending,
						Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}}
				f.version(pod)
				f.srcs.Put(pod)
			}
			runtime.GC()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var pods []*corev1.Pod
				for _, e := range clusterpod.Provisionable(f.cs.Pods.Reader, client.UnsafeDisableDeepCopy) {
					pods = append(pods, e.Object.DeepCopy())
				}
				if len(pods) != 100 {
					b.Fatalf("got %d pods, want 100", len(pods))
				}
			}
		})
	}
}
