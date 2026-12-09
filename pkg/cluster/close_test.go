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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
)

var _ = Describe("Close", func() {
	It("should stop following the overlay and leave no timers on the clock", func() {
		clk := test.NewClockView(env.Clock)
		s := karpentercluster.New(ctx, clk, env.Overlay, cloudProvider)

		nodeClaim := test.NodeClaim(v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{v1.NodePoolLabelKey: nodePool.Name}}})
		ExpectApplied(ctx, env.Client, nodeClaim)
		ExpectNominated(ctx, karpentercluster.Nomination(s), nodeClaim.Name)
		ExpectNodePoolCounts(s.NodePools, nodePool.Name, 1, 0, 0)
		Expect(s.Replicas.ReserveReplicas(nodePool.Name, 2, 2)).To(HaveLen(1))
		Expect(clk.Waiters()).To(Equal(2), "want the nomination's lapse timer and the reservation's expiry timer")

		s.Close()
		Expect(clk.HasWaiters()).To(BeFalse(), "a closed State still waits on the clock")
		s.Close()
		// A store that still followed the overlay would apply each write the overlay notifies.
		held, _ := s.NodeClaims.Get(nodeClaim.Name, client.UnsafeDisableDeepCopy)
		nodeClaim.Labels["changed"] = "true"
		ExpectApplied(ctx, env.Client, nodeClaim)
		after, _ := s.NodeClaims.Get(nodeClaim.Name, client.UnsafeDisableDeepCopy)
		Expect(after.Object).To(BeIdenticalTo(held.Object), "a closed State still follows the overlay")
	})
})
