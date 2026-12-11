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
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"sigs.k8s.io/karpenter/pkg/cluster/instancetype"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclass"
	"sigs.k8s.io/karpenter/pkg/cluster/nodepool"

	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/status"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"sigs.k8s.io/karpenter/pkg/apis"
	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/cluster/node"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	testv1alpha1 "sigs.k8s.io/karpenter/pkg/test/v1alpha1"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("NodePool", func() {
	// Changes NodeClaims and Nodes at random, concurrently, through the stores' own sources, and checks each NodePool's
	// fields against a recount of the stores by each field's definition: the usage, the NodeClaim counts, the
	// disruption counts, the drifted count, the cost and the node health.
	DescribeTable("should keep fields that match a recount of their definitions",
		func(seed uint64) {
			s := newState(options.ToContext(context.Background(), test.Options()), clock.RealClock{}, fake.NewCloudProvider(), WithRepairPolicyMatcher(testMatcher()))
			publishCostInstanceTypes(s)
			marks := &deletionMarks{holds: map[string]*nodepool.DisruptionHold{}}
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Go(func() {
					r := rand.New(rand.NewPCG(seed, uint64(w))) //nolint:gosec // a seeded source makes failures reproducible
					for i := range 400 {
						changeAtRandom(r, s, marks, fmt.Sprint(w*10000+i+1))
					}
				})
			}
			wg.Wait()
			want := recountNodePools(s)
			got := map[string]nodepool.Derived{}
			for _, name := range []string{"a", "b", "c"} {
				got[name] = state.DerivedOf(s.NodePools.Reader, name)
			}
			for _, name := range lo.Uniq(append(slices.Collect(maps.Keys(got)), slices.Collect(maps.Keys(want))...)) {
				Expect(nodePoolFieldsEquality.DeepEqual(nonzeroFields(got[name]), nonzeroFields(want[name]))).To(BeTrue(),
					"NodePool %q fields = %+v, want the recount %+v", name, got[name], want[name])
			}
		},
		Entry("seed=0", uint64(0)),
		Entry("seed=1", uint64(1)),
		Entry("seed=2", uint64(2)),
		Entry("seed=3", uint64(3)),
		Entry("seed=4", uint64(4)),
	)
})

// nodeResources is a node's resources with q CPU, as a NodeClaim contributes them.
func nodeResources(q string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(q), resources.Node: resource.MustParse("1")}
}

// deletionMarks are the deletion marks changeAtRandom holds, by NodeClaim name.
type deletionMarks struct {
	sync.Mutex
	holds map[string]*nodepool.DisruptionHold
}

// changeAtRandom makes one random change to a NodeClaim, its Node or its deletion mark.
func changeAtRandom(r *rand.Rand, s State, marks *deletionMarks, rv string) {
	// Each NodeClaim keeps one NodePool label; the NodePool members spec covers NodeClaims that move. Its Node sometimes
	// carries another, which moves the node's health but not its NodeClaim's counts.
	pools := []string{"a", "b", "c"}
	i := r.IntN(30)
	name, pool := fmt.Sprint("nc-", i), pools[i%3]
	switch r.IntN(10) {
	case 0:
		removeNodeClaim(s.NodeClaims, name)
	case 1:
		removeNode(s.Nodes, "node-"+name)
	case 2:
		if hold, ok := Deletion(s).Reserve(name, 0, func(nodepool.Entry) bool { return true }); ok && hold.Mark(true) {
			marks.Lock()
			marks.holds[name] = hold
			marks.Unlock()
		}
	case 3:
		marks.Lock()
		hold := marks.holds[name]
		delete(marks.holds, name)
		marks.Unlock()
		hold.Release()
	case 4, 5, 6:
		nc := &v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), ResourceVersion: rv, Labels: map[string]string{v1.NodePoolLabelKey: pool, corev1.LabelInstanceTypeStable: "small",
				v1.CapacityTypeLabelKey: lo.Ternary(r.IntN(2) == 0, v1.CapacityTypeSpot, v1.CapacityTypeOnDemand), corev1.LabelTopologyZone: "zone"}},
			Spec: v1.NodeClaimSpec{NodeClassRef: test.NodeClaim().Spec.NodeClassRef},
			Status: v1.NodeClaimStatus{Capacity: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(fmt.Sprint(1 + r.IntN(4))), corev1.ResourceMemory: resource.MustParse("0"),
			}},
		}
		if r.IntN(4) != 0 {
			nc.Status.ProviderID = "fake://" + name
		}
		if r.IntN(6) == 0 {
			delete(nc.Labels, corev1.LabelTopologyZone)
		}
		if r.IntN(5) == 0 {
			nc.DeletionTimestamp, nc.Finalizers = &metav1.Time{Time: time.Unix(1, 0)}, []string{"test"}
		}
		for _, condition := range []string{v1.ConditionTypeInitialized, v1.ConditionTypeDisruptionReason, v1.ConditionTypeRebooting, v1.ConditionTypeInstanceTerminating, v1.ConditionTypeDrifted} {
			if r.IntN(3) == 0 {
				nc.Status.Conditions = append(nc.Status.Conditions, status.Condition{
					Type: condition, Status: lo.Ternary(r.IntN(4) == 0, metav1.ConditionFalse, metav1.ConditionTrue), Reason: condition,
				})
			}
		}
		putNodeClaim(s.NodeClaims, nc)
	default:
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "node-" + name, UID: types.UID("node-" + name), ResourceVersion: rv,
				Labels: map[string]string{v1.NodePoolLabelKey: lo.Ternary(r.IntN(5) == 0, pools[(i+1)%3], pool), corev1.LabelInstanceTypeStable: "small"},
			},
			Spec: corev1.NodeSpec{ProviderID: "fake://" + name},
			Status: corev1.NodeStatus{
				Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(fmt.Sprint(1 + r.IntN(4)))},
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: lo.Ternary(r.IntN(3) == 0, corev1.ConditionFalse, corev1.ConditionTrue)},
					{Type: "BadNode", Status: lo.Ternary(r.IntN(3) == 0, corev1.ConditionFalse, corev1.ConditionTrue)},
				},
			},
		}
		if r.IntN(2) == 0 {
			node.Labels[v1.NodeInitializedLabelKey] = "true"
		}
		if r.IntN(5) != 0 {
			node.OwnerReferences = []metav1.OwnerReference{{APIVersion: apis.Group + "/v1", Kind: "NodeClaim", Name: name, UID: types.UID(name)}}
		}
		putNode(s.Nodes, node)
	}
}

// recountNodePools recounts each NodePool's fields from the NodeClaim and Node stores, by each field's definition.
func recountNodePools(s State) map[string]nodepool.Derived {
	want := map[string]nodepool.Derived{}
	update := func(name string, fn func(nodepool.Derived) nodepool.Derived) {
		if name != "" {
			want[name] = fn(want[name])
		}
	}
	for _, f := range s.NodeClaims.List() {
		nc := f.Object
		node := f.Derived.Linked.Node
		pool := nc.Labels[v1.NodePoolLabelKey]
		disrupted := lo.ContainsBy(nc.Status.Conditions, func(c status.Condition) bool {
			return c.Type == v1.ConditionTypeDisruptionReason && c.Status == metav1.ConditionTrue
		})
		// Usage: every NodeClaim's status.capacity and one node, until it's deleting or disrupted.
		if nc.DeletionTimestamp.IsZero() && !disrupted {
			update(pool, func(n nodepool.Derived) nodepool.Derived {
				n.Usage.Resources = resources.Merge(n.Usage.Resources, nc.Status.Capacity, corev1.ResourceList{resources.Node: resource.MustParse("1")})
				return n
			})
		}
		// NodeClaims: active or deleting.
		update(pool, func(n nodepool.Derived) nodepool.Derived {
			if !nc.DeletionTimestamp.IsZero() || disrupted {
				n.NodeClaims.Deleting++
			} else {
				n.NodeClaims.Active++
			}
			return n
		})
		// Drifted: the NodeClaims whose Drifted condition is true, until they're deleting.
		if !nodeclaim.Deleted(nc) && nodeclaim.ConditionTrue(nc, v1.ConditionTypeDrifted) {
			update(pool, func(n nodepool.Derived) nodepool.Derived { n.Drifted++; return n })
		}
		// Cost: every NodeClaim with each label that prices it, at its offering's price, until it's gone.
		if _, ok := nc.Labels[corev1.LabelTopologyZone]; ok {
			update(pool, func(n nodepool.Derived) nodepool.Derived {
				n.Cost += nodeclaim.CostOf(costPrices[nc.Labels[v1.CapacityTypeLabelKey]])
				return n
			})
		}
		if nc.Status.ProviderID == "" {
			continue
		}
		// Disruption: the launched, initialized or rebooting NodeClaims, and those disrupting or not ready.
		if nodeclaim.ConditionTrue(nc, v1.ConditionTypeInstanceTerminating) || (!nodeclaim.ConditionTrue(nc, v1.ConditionTypeInitialized) && !nodeclaim.Rebooting(nc)) {
			continue
		}
		update(pool, func(n nodepool.Derived) nodepool.Derived {
			n.Disruption.Nodes++
			switch {
			case nodeclaim.ViewOfNodeClaim(f).Deleting() || nodeclaim.Rebooting(nc):
				n.Disruption.Disrupting++
			case node == nil || nodeutils.GetCondition(node, corev1.NodeReady).Status != corev1.ConditionTrue:
				n.Disruption.NotReady++
			}
			return n
		})
	}
	// StatusUsage and CreatedNodeClaims: Usage and NodeClaims without holds, and nothing here holds.
	for name, n := range want {
		n.StatusUsage, n.CreatedNodeClaims = n.Usage.Resources, n.NodeClaims
		want[name] = n
	}
	// The NodePool's node health, from the Node store.
	for _, e := range s.Nodes.List() {
		obj := e.Object
		if !node.Tracked(obj) {
			continue
		}
		update(obj.Labels[v1.NodePoolLabelKey], func(n nodepool.Derived) nodepool.Derived {
			n.NodeHealth.Nodes++
			n.NodeHealth.Unhealthy += lo.Ternary(len(s.RepairPolicyMatcher.Match(obj)) > 0, 1, 0)
			return n
		})
	}
	return want
}

// nodePoolFieldsEquality is equality.Semantic with the drift back-off fields compared by their Equal, since
// equality.Semantic can't compare a time.Time, and the usage by what it counts, since it can't compare the unexported
// capacity a contribution holds.
var nodePoolFieldsEquality = func() conversion.Equalities {
	eq := conversion.EqualitiesOrDie(func(a, b nodepool.DriftBackoff) bool { return a.Equal(b) }, func(a, b nodepool.DriftWindow) bool { return a.Equal(b) },
		func(a, b nodepool.Usage) bool {
			return a.CapacityCounted == b.CapacityCounted && a.Deleting == b.Deleting && equality.Semantic.DeepEqual(a.Resources, b.Resources)
		})
	maps.Copy(eq.Equalities, equality.Semantic.Equalities)
	return eq
}()

// nonzeroFields drops the zero quantities a sum leaves, so that fields compare by what they count.
func nonzeroFields(f nodepool.Derived) nodepool.Derived {
	f.Usage.Resources = lo.OmitBy(f.Usage.Resources, func(_ corev1.ResourceName, q resource.Quantity) bool { return q.IsZero() })
	f.StatusUsage = lo.OmitBy(f.StatusUsage, func(_ corev1.ResourceName, q resource.Quantity) bool { return q.IsZero() })
	return f
}

// costPrices are the prices of the offerings of the instance type publishCostInstanceTypes publishes, by capacity type.
var costPrices = map[string]float64{v1.CapacityTypeSpot: 0.1, v1.CapacityTypeOnDemand: 0.2}

// publishCostInstanceTypes publishes, for the NodeClass of test.NodeClaim, one instance type, small, with an offering
// in zone of each capacity type costPrices prices, as the instance type feed does.
func publishCostInstanceTypes(s State) {
	GinkgoHelper()
	ref := *test.NodeClaim().Spec.NodeClassRef
	sources(s.NodeClaims).Put(&testv1alpha1.TestNodeClass{ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Generation: 1}})
	var offerings []cloudprovider.Offering
	for capacityType, price := range costPrices {
		offerings = append(offerings, cloudprovider.Offering{
			Requirements: scheduling.NewLabelRequirements(map[string]string{corev1.LabelTopologyZone: "zone", v1.CapacityTypeLabelKey: capacityType}),
			Price:        price, Available: true, Compatible: true,
		})
	}
	e, ok := nodeclass.Get(s.NodeClasses, ref)
	Expect(ok).To(BeTrue())
	Expect(Publisher(s).Publish(ref, &e, cloudprovider.InstanceTypeSet{
		Items: cloudprovider.InstanceTypes{fake.NewInstanceType("small", fake.WithOfferings(offerings...))}, ObservedGeneration: 1,
	})).To(Succeed())
	Expect(instancetype.Synced(s.InstanceTypes, ref)).To(BeTrue())
}
