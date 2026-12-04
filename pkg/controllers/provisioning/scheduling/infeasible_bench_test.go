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
	"context"
	"fmt"
	"testing"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/clock"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/injection"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	"sigs.k8s.io/karpenter/pkg/test"
)

// benchmarkWhatIf times the extra pass the provisioner runs for failed buffer pods: building a scheduler with
// AssumeAvailable (which copies every instance type) and solving one representative pod per buffer. It uses 5 NodePools
// with 800 instance types each, like the design doc's benchmark.
//   - buffers: number of representative pods (distinct buffers) to solve
//   - shape: "big" pods are bigger than every instance type, "reqs" fit everything but require a missing instance type,
//     "fits" fit an instance type that is out of capacity (feasible, so the what-if pass schedules them)
//   - iceFraction: every iceFraction-th instance type is out of capacity (0 for none)
func benchmarkWhatIf(b *testing.B, buffers int, shape string, iceFraction int) {
	ctx := options.ToContext(injection.WithControllerName(context.Background(), "provisioner.infeasibility"), test.Options())
	instanceTypes := fake.InstanceTypes(800)
	for i, it := range instanceTypes {
		if iceFraction > 0 && i%iceFraction == 0 {
			for _, o := range it.Offerings {
				o.Available = false
			}
		}
	}
	nodePools := lo.Times(5, func(i int) *v1.NodePool { return test.NodePool() })
	itMap := lo.SliceToMap(nodePools, func(np *v1.NodePool) (string, []*cloudprovider.InstanceType) { return np.Name, instanceTypes })
	pods := lo.Times(buffers, func(i int) *corev1.Pod {
		o := test.PodOptions{ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{}}}
		switch shape {
		case "big":
			o.ResourceRequirements.Requests[corev1.ResourceCPU] = resource.MustParse(fmt.Sprintf("%d", 1000+i))
		case "reqs":
			o.ResourceRequirements.Requests[corev1.ResourceCPU] = resource.MustParse("1")
			o.NodeRequirements = []corev1.NodeSelectorRequirement{{Key: corev1.LabelInstanceTypeStable, Operator: corev1.NodeSelectorOpIn, Values: []string{fmt.Sprintf("missing-%d", i)}}}
		case "fits":
			o.ResourceRequirements.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		}
		p := test.UnschedulablePod(o)
		p.UID = types.UID(fmt.Sprintf("pod-%d", i))
		return p
	})
	cp := fake.NewCloudProvider()
	cp.InstanceTypes = instanceTypes
	client := fakecr.NewFakeClient()
	clk := &clock.RealClock{}
	cl := state.NewCluster(clk, client, cp)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		topology, err := scheduling.NewTopology(ctx, client, cl, nil, nodePools, itMap, pods)
		if err != nil {
			b.Fatal(err)
		}
		s := scheduling.NewScheduler(ctx, client, nodePools, cl, nil, topology, itMap, nil, events.NewRecorder(&record.FakeRecorder{}), clk, nil, nil, nil, nil, scheduling.AssumeAvailable)
		results, err := s.Solve(ctx, pods)
		if err != nil {
			b.Fatal(err)
		}
		want := lo.Ternary(shape == "fits", 0, len(pods))
		if len(results.PodErrors) != want {
			b.Fatalf("expected %d failures, got %d", want, len(results.PodErrors))
		}
	}
}

func BenchmarkWhatIf1Big(b *testing.B)          { benchmarkWhatIf(b, 1, "big", 0) }
func BenchmarkWhatIf1Reqs(b *testing.B)         { benchmarkWhatIf(b, 1, "reqs", 0) }
func BenchmarkWhatIf1FitsICE(b *testing.B)      { benchmarkWhatIf(b, 1, "fits", 1) }
func BenchmarkWhatIf100Big(b *testing.B)        { benchmarkWhatIf(b, 100, "big", 0) }
func BenchmarkWhatIf100BigHalfICE(b *testing.B) { benchmarkWhatIf(b, 100, "big", 2) }
func BenchmarkWhatIf100Reqs(b *testing.B)       { benchmarkWhatIf(b, 100, "reqs", 0) }
func BenchmarkWhatIf100FitsAllICE(b *testing.B) { benchmarkWhatIf(b, 100, "fits", 1) }
