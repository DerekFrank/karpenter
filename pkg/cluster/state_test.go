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
	"context"
	"fmt"
	"iter"
	"math/rand"
	"net"
	"sync"
	"time"

	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"

	"sigs.k8s.io/karpenter/pkg/cluster/clusterwide"
	"sigs.k8s.io/karpenter/pkg/cluster/nodeclaim"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	cloudproviderapi "k8s.io/cloud-provider/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	clusterdaemonset "sigs.k8s.io/karpenter/pkg/cluster/daemonset"
	clusternode "sigs.k8s.io/karpenter/pkg/cluster/node"
	clusterpod "sigs.k8s.io/karpenter/pkg/cluster/pod"
	clusterpvc "sigs.k8s.io/karpenter/pkg/cluster/pvc"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
	. "sigs.k8s.io/karpenter/pkg/test/expectations"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

var _ = Describe("Volume Usage/Limits", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	var csiNode *storagev1.CSINode
	var sc *storagev1.StorageClass
	BeforeEach(func() {
		instanceType := cloudProvider.InstanceTypeList()[0]
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: instanceType.Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
		sc = test.StorageClass(test.StorageClassOptions{
			ObjectMeta:  metav1.ObjectMeta{Name: "my-storage-class"},
			Provisioner: new(csiProvider),
			Zones:       []string{"test-zone-1"},
		})
		csiNode = &storagev1.CSINode{
			ObjectMeta: metav1.ObjectMeta{
				Name: node.Name,
			},
			Spec: storagev1.CSINodeSpec{
				Drivers: []storagev1.CSINodeDriver{
					{
						Name:   csiProvider,
						NodeID: "fake-node-id",
						Allocatable: &storagev1.VolumeNodeResources{
							Count: new(int32(10)),
						},
					},
				},
			},
		}
	})
	It("should hydrate the volume usage on a Node update", func() {
		ExpectApplied(ctx, env.Client, sc, csiNode)
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		for range 10 {
			pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: new(sc.Name),
			})
			pod := test.Pod(test.PodOptions{
				PersistentVolumeClaims: []string{pvc.Name},
			})
			ExpectApplied(ctx, env.Client, pvc, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			// The driver controller resolves the PVC's driver.
			ExpectReconcileSucceeded(ctx, pvcDriverController, client.ObjectKeyFromObject(pvc))
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding more volumes should cause an error since we are at the volume limits
			g.Expect(view.VolumeUsage().ExceedsLimits(scheduling.Volumes{
				csiProvider: sets.New("test"),
			})).ToNot(BeNil())
		})
	})
	It("should drop the driver of a PVC deleted while the initial list resolved it", func() {
		pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{StorageClassName: new(sc.Name)})
		ExpectApplied(ctx, env.Client, sc, pvc)
		reader := &blockingStorageClassReader{Reader: env.Overlay, blocked: make(chan struct{}), release: make(chan struct{})}
		feed := cs.PVCDriverFeed(reader)
		hydrated := make(chan error, 1)
		go func() { hydrated <- feed.Hydrate(ctx) }()
		Eventually(reader.blocked).Should(BeClosed(), "the initial list read the PVC, and is resolving its driver")
		ExpectDeleted(ctx, env.Client, pvc)
		reconciled := make(chan error, 1)
		go func() {
			_, err := feed.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(pvc)})
			reconciled <- err
		}()
		// A worker the initial list doesn't hold back feeds the PVC gone within this.
		select {
		case <-reconciled:
			reconciled <- nil
		case <-time.After(time.Second):
		}
		close(reader.release)
		Eventually(hydrated).Should(Receive(Succeed()))
		Eventually(reconciled).Should(Receive(Succeed()))
		Expect(clusterpvc.Resolved(cs.PVCs.Reader, client.ObjectKeyFromObject(pvc))).To(BeFalse(), "held the driver of a PVC that's gone")
	})
	DescribeTable("should treat a published driver without an attachment limit as unbounded",
		func(allocatable *storagev1.VolumeNodeResources) {
			csiNode.Spec.Drivers[0].Allocatable = allocatable
			ExpectApplied(ctx, env.Client, csiNode)
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				volumeUsage := view.VolumeUsage()
				volumeUsage.AddFallbackLimit(csiProvider, 1)
				g.Expect(volumeUsage.ExceedsLimits(scheduling.Volumes{
					csiProvider: sets.New("volume-a", "volume-b"),
				})).To(Succeed())
			})
		},
		Entry("without allocatable data", nil),
		Entry("without an allocatable count", &storagev1.VolumeNodeResources{}),
	)
	It("should maintain the volume usage state when receiving NodeClaim updates", func() {
		ExpectApplied(ctx, env.Client, sc, csiNode)
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		for range 10 {
			pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: new(sc.Name),
			})
			pod := test.Pod(test.PodOptions{
				PersistentVolumeClaims: []string{pvc.Name},
			})
			ExpectApplied(ctx, env.Client, pvc, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			// The driver controller resolves the PVC's driver.
			ExpectReconcileSucceeded(ctx, pvcDriverController, client.ObjectKeyFromObject(pvc))
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding more volumes should cause an error since we are at the volume limits
			g.Expect(view.VolumeUsage().ExceedsLimits(scheduling.Volumes{
				csiProvider: sets.New("test"),
			})).ToNot(BeNil())
		})
	})
	It("should ignore the volume usage limits breach if the pod update is for an already tracked pod", func() {
		ExpectApplied(ctx, env.Client, sc, csiNode)
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		var pvcs []*corev1.PersistentVolumeClaim
		for range 10 {
			pvc := test.PersistentVolumeClaim(test.PersistentVolumeClaimOptions{
				StorageClassName: new(sc.Name),
			})
			pod := test.Pod(test.PodOptions{
				PersistentVolumeClaims: []string{pvc.Name},
			})
			pvcs = append(pvcs, pvc)
			ExpectApplied(ctx, env.Client, pvc, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			// The driver controller resolves the PVC's driver.
			ExpectReconcileSucceeded(ctx, pvcDriverController, client.ObjectKeyFromObject(pvc))
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding more volumes should not cause an error since this PVC volume is already tracked
			g.Expect(view.VolumeUsage().ExceedsLimits(scheduling.Volumes{
				csiProvider: sets.New(client.ObjectKeyFromObject(pvcs[5]).String()),
			})).To(BeNil())
		})
	})
})

var _ = Describe("HostPort Usage", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	BeforeEach(func() {
		instanceType := cloudProvider.InstanceTypeList()[0]
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: instanceType.Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
	})
	It("should hydrate the HostPort usage on a Node update", func() {
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		for i := range 10 {
			pod := test.Pod(test.PodOptions{
				HostPorts: []int32{int32(i)},
			})
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding a conflicting host port should cause an error
			g.Expect(view.HostPortUsage().Conflicts(test.Pod(), []scheduling.HostPort{
				{
					IP:       net.IP("0.0.0.0"),
					Port:     int32(5),
					Protocol: corev1.ProtocolTCP,
				},
			})).ToNot(BeNil())
		})
	})
	It("should maintain the host port usage state when receiving NodeClaim updates", func() {
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		for i := range 10 {
			pod := test.Pod(test.PodOptions{
				HostPorts: []int32{int32(i)},
			})
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding a conflicting host port should cause an error
			g.Expect(view.HostPortUsage().Conflicts(test.Pod(), []scheduling.HostPort{
				{
					IP:       net.IP("0.0.0.0"),
					Port:     int32(5),
					Protocol: corev1.ProtocolTCP,
				},
			})).ToNot(BeNil())
		})
	})
	It("should ignore the host port usage conflict if the pod update is for an already tracked pod", func() {
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		var pods []*corev1.Pod
		for i := range 10 {
			pod := test.Pod(test.PodOptions{
				HostPorts: []int32{int32(i)},
			})
			pods = append(pods, pod)
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
		}
		ExpectNodeViewCount("==", 1)
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			// Adding a conflicting host port should not cause an error since this port is already tracked for the pod
			g.Expect(view.HostPortUsage().Conflicts(pods[5], []scheduling.HostPort{
				{
					IP:       net.IP("0.0.0.0"),
					Port:     int32(5),
					Protocol: corev1.ProtocolTCP,
				},
			})).To(BeNil())
		})
	})
})

var _ = Describe("Node Deletion", func() {
	It("should not leak a node when the NodeClaim and Node names match", func() {
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
				},
			},
		})
		node.Name = nodeClaim.Name

		node = ExpectLinked(ctx, env.Client, nodeClaim, node)

		ExpectNodeViewCount("==", 1)

		// Expect that the node isn't leaked due to names matching. Once its NodeClaim is gone, the Node is orphaned, and
		// an orphaned Node is no node the scheduler reads.
		ExpectDeleted(ctx, env.Client, nodeClaim)
		ExpectNodeViewCount("==", 0)
		ExpectDeleted(ctx, env.Client, node)
		ExpectNodeViewCount("==", 0)
	})
})

var _ = Describe("Node Resource Level", func() {
	It("should not count pods not bound to nodes", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})
		pod2 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("2"),
				}},
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, pod2)
		ExpectApplied(ctx, env.Client, node)

		// two pods, but neither is bound to the node so the node's CPU requests should be zero
		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0.0")}, nodeclaim.NodeView.PodRequests)
	})
	It("should count new pods bound to nodes", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})
		pod2 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("2"),
				}},
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, pod2)
		ExpectApplied(ctx, env.Client, node)

		ExpectManualBinding(ctx, env.Client, pod1, node)

		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.5")}, nodeclaim.NodeView.PodRequests)

		ExpectManualBinding(ctx, env.Client, pod2, node)
		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3.5")}, nodeclaim.NodeView.PodRequests)
	})
	It("should count existing pods bound to nodes", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})
		pod2 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("2"),
				}},
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})

		// simulate a node that already exists in our cluster
		ExpectApplied(ctx, env.Client, pod1, pod2)
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, pod1, node)
		ExpectManualBinding(ctx, env.Client, pod2, node)

		// that we just noticed
		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3.5")}, nodeclaim.NodeView.PodRequests)
	})
	It("should subtract requests if the pod is deleted", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})
		pod2 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("2"),
				}},
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, pod2)
		ExpectApplied(ctx, env.Client, node)

		ExpectManualBinding(ctx, env.Client, pod1, node)
		ExpectManualBinding(ctx, env.Client, pod2, node)

		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3.5")}, nodeclaim.NodeView.PodRequests)

		// delete the pods and the CPU usage should go down
		ExpectDeleted(ctx, env.Client, pod2)
		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.5")}, nodeclaim.NodeView.PodRequests)

		ExpectDeleted(ctx, env.Client, pod1)
		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}, nodeclaim.NodeView.PodRequests)
	})
	It("should not add requests if the pod is terminal", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
			Phase: corev1.PodFailed,
		})
		pod2 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("2"),
				}},
			Phase: corev1.PodSucceeded,
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, pod2)
		ExpectApplied(ctx, env.Client, node)

		ExpectManualBinding(ctx, env.Client, pod1, node)
		ExpectManualBinding(ctx, env.Client, pod2, node)

		expectViewResources(node, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}, nodeclaim.NodeView.PodRequests)
	})
	It("should stop tracking nodes that are deleted", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1)
		ExpectApplied(ctx, env.Client, node)

		ExpectManualBinding(ctx, env.Client, pod1, node)

		Eventually(func(g Gomega) {
			for n := range nodeViews() {
				expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2.5")}, n.Available())
				expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.5")}, n.PodRequests())
			}
		}).Should(Succeed())

		// delete the node and its view should disappear as well
		ExpectDeleted(ctx, env.Client, node)
		ExpectNodeViewCount("==", 0)
	})
	It("should track pods correctly if we miss events or they are consolidated", func() {
		pod1 := test.UnschedulablePod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Name: "stateful-set-pod"},
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})

		node1 := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, node1)

		ExpectManualBinding(ctx, env.Client, pod1, node1)

		Eventually(func(g Gomega) {
			for n := range nodeViews() {
				expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2.5")}, n.Available())
				expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1.5")}, n.PodRequests())
			}
		}).Should(Succeed())

		ExpectDeleted(ctx, env.Client, pod1)

		// second node has more capacity
		node2 := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("8"),
			},
			ProviderID: test.RandomProviderID(),
		})

		// and the pod can only bind to node2 due to the resource request
		pod2 := test.UnschedulablePod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Name: "stateful-set-pod"},
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("5.0"),
				}},
		})

		ExpectApplied(ctx, env.Client, pod2, node2)
		ExpectManualBinding(ctx, env.Client, pod2, node2)
		// deleted the pod and then recreated it, but simulated only receiving an event on the new pod after it has
		// bound and not getting the new node event entirely

		Eventually(func(g Gomega) {
			for n := range nodeViews() {
				if n.Node().Name == node1.Name {
					// not on node1 any longer, so it should be fully free
					expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}, n.Available())
					expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}, n.PodRequests())
				} else {
					expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}, n.Available())
					expectResources(g, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5")}, n.PodRequests())
				}
			}
		}).Should(Succeed())

	})
	// nolint:gosec
	It("should maintain a correct count of resource usage as pods are deleted/added", func() {
		var pods []*corev1.Pod
		for range 100 {
			pods = append(pods, test.UnschedulablePod(test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{
					Requests: map[corev1.ResourceName]resource.Quantity{
						corev1.ResourceCPU: resource.MustParse(fmt.Sprintf("%1.1f", rand.Float64()*2)),
					}},
			}))
		}
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:  resource.MustParse("200"),
				corev1.ResourcePods: resource.MustParse("500"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, node)
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU:  resource.MustParse("0"),
			corev1.ResourcePods: resource.MustParse("0"),
		}, nodeclaim.NodeView.PodRequests)

		sum := 0.0
		podCount := 0
		for _, pod := range pods {
			ExpectApplied(ctx, env.Client, pod)
			ExpectManualBinding(ctx, env.Client, pod, node)
			podCount++

			sum += pod.Spec.Containers[0].Resources.Requests.Cpu().AsApproximateFloat64()
			expectViewResources(node, corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse(fmt.Sprintf("%1.1f", sum)),
				corev1.ResourcePods: resource.MustParse(fmt.Sprintf("%d", podCount)),
			}, nodeclaim.NodeView.PodRequests)
		}

		for _, pod := range pods {
			ExpectDeleted(ctx, env.Client, pod)
			sum -= pod.Spec.Containers[0].Resources.Requests.Cpu().AsApproximateFloat64()
			podCount--
			expectViewResources(node, corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse(fmt.Sprintf("%1.1f", sum)),
				corev1.ResourcePods: resource.MustParse(fmt.Sprintf("%d", podCount)),
			}, nodeclaim.NodeView.PodRequests)
		}
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU:  resource.MustParse("0"),
			corev1.ResourcePods: resource.MustParse("0"),
		}, nodeclaim.NodeView.PodRequests)
	})
	It("should track daemonset requested resources separately", func() {
		ds := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, ds)
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(ds), ds)).To(Succeed())

		pod1 := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
		})

		dsPod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				}},
		})
		dsPod.OwnerReferences = append(dsPod.OwnerReferences, metav1.OwnerReference{
			APIVersion:         "apps/v1",
			Kind:               "DaemonSet",
			Name:               ds.Name,
			UID:                ds.UID,
			Controller:         new(true),
			BlockOwnerDeletion: new(true),
		})

		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, pod1, node)

		ExpectManualBinding(ctx, env.Client, pod1, node)

		// daemonset pod isn't bound yet
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("0"),
			corev1.ResourceMemory: resource.MustParse("0"),
		}, nodeclaim.NodeView.DaemonSetRequests)
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1.5"),
		}, nodeclaim.NodeView.PodRequests)

		ExpectApplied(ctx, env.Client, dsPod)
		ExpectManualBinding(ctx, env.Client, dsPod, node)

		// just the DS request portion
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, nodeclaim.NodeView.DaemonSetRequests)
		// total request
		expectViewResources(node, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2.5"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, nodeclaim.NodeView.PodRequests)
	})
	It("should mark node for deletion when node is deleted", func() {
		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
				},
				Finalizers: []string{v1.TerminationFinalizer},
			},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})
		ExpectApplied(ctx, env.Client, node)

		ExpectNodeViewCount("==", 1)

		Expect(env.Client.Delete(ctx, node)).To(Succeed())

		ExpectNodeExists(ctx, env.Client, node.Name)
		// An unmanaged Node with a deletion timestamp is deleting: its pods reschedule.
		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			g.Expect(view.Node().DeletionTimestamp.IsZero()).To(BeFalse())
		})
	})
	It("should mark node for deletion when nodeclaim is deleted", func() {
		nodeClaim := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Finalizers: []string{v1.TerminationFinalizer},
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
				},
			},
			Spec: v1.NodeClaimSpec{
				Requirements: []v1.NodeSelectorRequirementWithMinValues{
					{
						Key:      corev1.LabelInstanceTypeStable,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{cloudProvider.InstanceTypeList()[0].Name},
					},
					{
						Key:      corev1.LabelTopologyZone,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"test-zone-1"},
					},
				},
				NodeClassRef: &v1.NodeClassReference{
					Group: "karpenter.test.sh",
					Kind:  "TestNodeClass",
					Name:  "default",
				},
			},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU:              resource.MustParse("2"),
					corev1.ResourceMemory:           resource.MustParse("32Gi"),
					corev1.ResourceEphemeralStorage: resource.MustParse("20Gi"),
				},
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:              resource.MustParse("1"),
					corev1.ResourceMemory:           resource.MustParse("30Gi"),
					corev1.ResourceEphemeralStorage: resource.MustParse("18Gi"),
				},
			},
		})
		node := test.NodeClaimLinkedNode(nodeClaim)
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		ExpectNodeViewCount("==", 1)

		Expect(env.Client.Delete(ctx, nodeClaim)).To(Succeed())
		ExpectExists(ctx, env.Client, nodeClaim)

		Expect(nodeclaim.ViewOfNodeClaim(ExpectNodeClaimEntryExists(cs, nodeClaim)).Deleting()).To(BeTrue())
		Expect(nodeclaim.ViewOfNodeClaim(nodeClaimEntryOf(node)).Deleting()).To(BeTrue())
	})
	It("should nominate the node until the nomination time passes", func() {
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					v1.NodePoolLabelKey:            nodePool.Name,
					corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
				},
				Finalizers: []string{v1.TerminationFinalizer},
			},
			Status: v1.NodeClaimStatus{
				Allocatable: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
			},
		})
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)

		ExpectNominated(ctx, karpentercluster.Nomination(cs), nodeClaim.Name)

		// Expect that the node is now nominated
		Expect(nodeclaim.Nominated(nodeClaimEntryOf(node))).To(BeTrue())
		env.Clock.Step(time.Second * 10) // nomination window is 20s so it should still be nominated
		Expect(nodeclaim.Nominated(nodeClaimEntryOf(node))).To(BeTrue())
		env.Clock.Step(time.Second * 11) // past 20s, node should no longer be nominated
		Expect(nodeclaim.Nominated(nodeClaimEntryOf(node))).To(BeFalse())
	})
	It("should handle a node changing from no providerID to registering a providerID", func() {
		node := test.Node()
		ExpectApplied(ctx, env.Client, node)

		ExpectNodeViewCount("==", 1)
		ExpectNodeViewExists(cs, node)

		// Change the providerID; this mocks CCM adding the providerID onto the node after registration
		node.Spec.ProviderID = fmt.Sprintf("fake://%s", node.Name)
		ExpectApplied(ctx, env.Client, node)

		ExpectNodeViewCount("==", 1)
		ExpectNodeViewExists(cs, node)
	})
})

var _ = Describe("Pod Anti-Affinity", func() {
	It("should track pods with required anti-affinity", func() {
		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
			PodAntiRequirements: []corev1.PodAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"foo": "bar"},
					},
					TopologyKey: corev1.LabelTopologyZone,
				},
			},
		})

		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})

		ExpectApplied(ctx, env.Client, pod)
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, pod, node)

		Eventually(antiAffinityPods).Should(ConsistOf(pod.Name))
	})
	It("should not track pods with preferred anti-affinity", func() {
		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
			PodAntiPreferences: []corev1.WeightedPodAffinityTerm{
				{
					Weight: 15,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"foo": "bar"},
						},
						TopologyKey: corev1.LabelTopologyZone,
					},
				},
			},
		})

		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})

		ExpectApplied(ctx, env.Client, pod)
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, pod, node)

		// The Node's usage counts the bound pod, so its anti-affinity has been read.
		Eventually(func(g Gomega) {
			n, ok := cs.Nodes.Get(node.Name)
			g.Expect(ok).To(BeTrue())
			g.Expect(n.Derived.Usage.Pods).To(Equal(1))
		}).Should(Succeed())
		Consistently(antiAffinityPods).Should(BeEmpty())
	})
	It("should stop tracking pods with required anti-affinity if the pod is deleted", func() {
		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
			PodAntiRequirements: []corev1.PodAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"foo": "bar"},
					},
					TopologyKey: corev1.LabelTopologyZone,
				},
			},
		})

		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})

		ExpectApplied(ctx, env.Client, pod)
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, pod, node)

		Eventually(antiAffinityPods).Should(ConsistOf(pod.Name))

		ExpectDeleted(ctx, env.Client, client.Object(pod))
		Eventually(antiAffinityPods).Should(BeEmpty())
	})
	It("should handle events out of order", func() {
		pod := test.UnschedulablePod(test.PodOptions{
			ResourceRequirements: corev1.ResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceCPU: resource.MustParse("1.5"),
				}},
			PodAntiRequirements: []corev1.PodAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"foo": "bar"},
					},
					TopologyKey: corev1.LabelTopologyZone,
				},
			},
		})

		node := test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Allocatable: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("4"),
			},
			ProviderID: test.RandomProviderID(),
		})

		ExpectApplied(ctx, env.Client, pod)
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, pod, node)
		Eventually(antiAffinityPods).Should(ConsistOf(pod.Name))

		// simulate receiving the node deletion before the pod deletion
		ExpectDeleted(ctx, env.Client, node)

		Eventually(antiAffinityPods).Should(BeEmpty())
	})
})

var _ = Describe("NodeClaimsLaunched", func() {
	It("should be true once every NodeClaim has launched", func() {
		// Deploy 1000 nodeClaims and sync them all with the cluster
		var wg sync.WaitGroup
		for range 1000 {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				nodeClaim := test.NodeClaim(v1.NodeClaim{
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					},
				})
				ExpectApplied(ctx, env.Client, nodeClaim)
			}()
		}
		wg.Wait()
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
	})
	It("should be true once every NodeClaim has launched, alongside registered and unmanaged Nodes", func() {
		// Deploy 250 nodes to the cluster that also have nodeclaims
		var wg sync.WaitGroup
		for range 250 {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				node := test.Node(test.NodeOptions{
					ProviderID: test.RandomProviderID(),
				})
				nodeClaim := test.NodeClaim(v1.NodeClaim{
					Status: v1.NodeClaimStatus{
						ProviderID: node.Spec.ProviderID,
					},
				})
				ExpectLinked(ctx, env.Client, nodeClaim, node)
			}()
		}
		wg.Wait()
		// Deploy 250 nodes to the cluster
		for range 250 {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				node := test.Node(test.NodeOptions{
					ProviderID: test.RandomProviderID(),
				})
				ExpectApplied(ctx, env.Client, node)
			}()
		}
		wg.Wait()
		// Deploy 500 nodeclaims and sync them all with the cluster
		for range 500 {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				nodeClaim := test.NodeClaim(v1.NodeClaim{
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					},
				})
				ExpectApplied(ctx, env.Client, nodeClaim)
			}()
		}
		wg.Wait()
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
	})
	It("should be true once every registered NodeClaim has launched", func() {
		// Deploy 500 nodeClaims to the cluster, apply the linked nodes, but don't sync them
		var wg sync.WaitGroup
		for range 500 {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				nodeClaim := test.NodeClaim(v1.NodeClaim{
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					},
				})
				node := test.Node(test.NodeOptions{
					ProviderID: nodeClaim.Status.ProviderID,
				})
				ExpectLinked(ctx, env.Client, nodeClaim, node)
			}()
		}
		wg.Wait()
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
	})
	It("should be false while a NodeClaim has no providerID", func() {
		// Deploy 1000 nodeClaims and sync them all with the cluster
		var wg sync.WaitGroup
		for i := range 1000 {
			wg.Add(1)
			go func(index int) {
				defer GinkgoRecover()
				defer wg.Done()
				nodeClaim := test.NodeClaim(v1.NodeClaim{
					Status: v1.NodeClaimStatus{
						ProviderID: test.RandomProviderID(),
					},
				})
				// One of them doesn't have its providerID
				if index == 900 {
					nodeClaim.Status.ProviderID = ""
				}
				ExpectApplied(ctx, env.Client, nodeClaim)
			}(i)
		}
		wg.Wait()
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())
	})
	It("should be false while a NodeClaim hasn't launched", func() {
		nodeClaim := test.NodeClaim()
		nodeClaim.Status.ProviderID = ""

		ExpectApplied(ctx, env.Client, nodeClaim)
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())
	})
	It("should be true once an unlaunched NodeClaim is deleted", func() {
		nodeClaim := test.NodeClaim(v1.NodeClaim{})
		nodeClaim.Status.ProviderID = ""

		ExpectApplied(ctx, env.Client, nodeClaim)
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeFalse())

		ExpectDeleted(ctx, env.Client, nodeClaim)
		Eventually(func() bool { return clusterwide.NodeClaimsLaunched(cs.Cluster.Reader) }).Should(BeTrue())
	})
})

var _ = Describe("Provisionable Pods", func() {
	provisionable := func() []string {
		var names []string
		for _, e := range clusterpod.Provisionable(cs.Pods.Reader, client.UnsafeDisableDeepCopy) {
			names = append(names, e.Object.Name)
		}
		return names
	}
	It("should list the pods that wait for the provisioner, until they bind", func() {
		waiting, other := test.UnschedulablePod(), test.UnschedulablePod()
		unmarked := test.Pod() // pending, which the kube-scheduler hasn't marked unschedulable
		ExpectApplied(ctx, env.Client, waiting, other, unmarked)
		Eventually(provisionable).Should(ConsistOf(waiting.Name, other.Name))

		node := test.Node()
		ExpectApplied(ctx, env.Client, node)
		ExpectManualBinding(ctx, env.Client, waiting, node)
		Eventually(provisionable).Should(ConsistOf(other.Name))

		ExpectDeleted(ctx, env.Client, other)
		Eventually(provisionable).Should(BeEmpty())
	})
	It("should list a pod once the kube-scheduler marks it unschedulable", func() {
		pod := test.Pod()
		ExpectApplied(ctx, env.Client, pod)
		Consistently(provisionable).Should(BeEmpty())

		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
		ExpectApplied(ctx, env.Client, pod)
		Eventually(provisionable).Should(ConsistOf(pod.Name))
	})
})

var _ = Describe("DaemonSet Pods", func() {
	It("should have no pod for a DaemonSet with none", func() {
		daemonset := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, daemonset)
		Consistently(func() *corev1.Pod { return daemonSetPod(daemonset) }).Should(BeNil())
	})
	It("should return a DaemonSet's pod once it's created", func() {
		daemonset := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, daemonset)
		daemonsetPod := test.UnschedulablePod(
			test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "apps/v1",
							Kind:               "DaemonSet",
							Name:               daemonset.Name,
							UID:                daemonset.UID,
							Controller:         new(true),
							BlockOwnerDeletion: new(true),
						},
					},
				},
			})
		daemonsetPod.Spec = daemonset.Spec.Template.Spec
		ExpectApplied(ctx, env.Client, daemonsetPod)

		expectDaemonSetPod(daemonset, daemonsetPod)
	})
	It("should return the DaemonSet's newest pod", func() {
		daemonset := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, daemonset)
		daemonsetPod1 := test.UnschedulablePod(
			test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "apps/v1",
							Kind:               "DaemonSet",
							Name:               daemonset.Name,
							UID:                daemonset.UID,
							Controller:         new(true),
							BlockOwnerDeletion: new(true),
						},
					},
				},
			})
		daemonsetPod1.Spec = daemonset.Spec.Template.Spec
		ExpectApplied(ctx, env.Client, daemonsetPod1)

		expectDaemonSetPod(daemonset, daemonsetPod1)

		daemonsetPod2 := test.UnschedulablePod(
			test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "apps/v1",
							Kind:               "DaemonSet",
							Name:               daemonset.Name,
							UID:                daemonset.UID,
							Controller:         new(true),
							BlockOwnerDeletion: new(true),
						},
					},
				},
			})
		time.Sleep(time.Second) // Making sure the two pods have different creationTime
		daemonsetPod2.Spec = daemonset.Spec.Template.Spec
		ExpectApplied(ctx, env.Client, daemonsetPod2)
		expectDaemonSetPod(daemonset, daemonsetPod2)
	})
	It("should sample the newest pod left until the DaemonSet's last pod goes", func() {
		daemonset := test.DaemonSet()
		ExpectApplied(ctx, env.Client, daemonset)
		owned := func() *corev1.Pod {
			pod := test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "DaemonSet", Name: daemonset.Name, UID: daemonset.UID, Controller: new(true),
			}}}})
			pod.Spec = daemonset.Spec.Template.Spec
			return pod
		}
		older, newer := owned(), owned()
		ExpectApplied(ctx, env.Client, older)
		time.Sleep(time.Second) // Making sure the two pods have different creationTime
		ExpectApplied(ctx, env.Client, newer)
		Eventually(func() string { return daemonSetPodName(daemonset) }).Should(Equal(newer.Name))

		// The sample is the newest pod left, chosen at read time from the DaemonSet's pods.
		ExpectDeleted(ctx, env.Client, newer)
		Eventually(func() string { return daemonSetPodName(daemonset) }).Should(Equal(older.Name))

		// The DaemonSet goes with its last pod, though the DaemonSet itself remains.
		ExpectDeleted(ctx, env.Client, older)
		Eventually(func() *corev1.Pod { return daemonSetPod(daemonset) }).Should(BeNil())
	})
	It("should drop the DaemonSet's pod once the pod is orphaned", func() {
		daemonset := test.DaemonSet()
		ExpectApplied(ctx, env.Client, daemonset)
		pod := test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "DaemonSet", Name: daemonset.Name, UID: daemonset.UID, Controller: new(true),
		}}}})
		ExpectApplied(ctx, env.Client, pod)
		Eventually(func() *corev1.Pod { return daemonSetPod(daemonset) }).ShouldNot(BeNil())

		// The garbage collector orphans a deleted DaemonSet's pods by dropping their owner reference.
		ExpectDeleted(ctx, env.Client, daemonset)
		pod.OwnerReferences = nil
		ExpectApplied(ctx, env.Client, pod)
		Eventually(func() *corev1.Pod { return daemonSetPod(daemonset) }).Should(BeNil())
	})
	It("should sample the newest pod left once the newest is orphaned from a DaemonSet that remains", func() {
		daemonset := test.DaemonSet()
		ExpectApplied(ctx, env.Client, daemonset)
		owned := func() *corev1.Pod {
			return test.UnschedulablePod(test.PodOptions{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "DaemonSet", Name: daemonset.Name, UID: daemonset.UID, Controller: new(true),
			}}}})
		}
		older, newer := owned(), owned()
		ExpectApplied(ctx, env.Client, older)
		time.Sleep(time.Second) // Making sure the two pods have different creationTime
		ExpectApplied(ctx, env.Client, newer)
		Eventually(func() string { return daemonSetPodName(daemonset) }).Should(Equal(newer.Name))

		// The DaemonSet's Latest still names the orphaned pod, which no longer samples it.
		newer.OwnerReferences = nil
		ExpectApplied(ctx, env.Client, newer)
		Eventually(func() string { return daemonSetPodName(daemonset) }).Should(Equal(older.Name))
	})
	It("should have no pod for a DaemonSet once it and its pod are deleted", func() {
		daemonset := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, daemonset)
		daemonsetPod := test.UnschedulablePod(
			test.PodOptions{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "apps/v1",
							Kind:               "DaemonSet",
							Name:               daemonset.Name,
							UID:                daemonset.UID,
							Controller:         new(true),
							BlockOwnerDeletion: new(true),
						},
					},
				},
			})
		daemonsetPod.Spec = daemonset.Spec.Template.Spec
		ExpectApplied(ctx, env.Client, daemonsetPod)

		expectDaemonSetPod(daemonset, daemonsetPod)

		ExpectDeleted(ctx, env.Client, daemonset, daemonsetPod)

		Eventually(func() *corev1.Pod { return daemonSetPod(daemonset) }).Should(BeNil())
	})
	It("should return only pods the DaemonSet owns", func() {
		daemonset := test.DaemonSet(
			test.DaemonSetOptions{PodOptions: test.PodOptions{
				ResourceRequirements: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		)
		ExpectApplied(ctx, env.Client, daemonset)
		otherPods := test.Pods(1000, test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: daemonset.Namespace,
			},
		})
		ExpectApplied(ctx, env.Client, lo.Map(otherPods, func(p *corev1.Pod, _ int) client.Object { return p })...)
		Consistently(func() *corev1.Pod { return daemonSetPod(daemonset) }).Should(BeNil())
	})
})

var _ = Describe("Data Races", func() {
	var wg sync.WaitGroup
	var cancelCtx context.Context
	var cancel context.CancelFunc
	BeforeEach(func() {
		cancelCtx, cancel = context.WithCancel(ctx)
	})
	AfterEach(func() {
		cancel()
		wg.Wait()
	})
	It("should ensure that calling NodeClaimsLaunched() is valid while making updates to NodeClaims", func() {
		// Keep calling NodeClaimsLaunched for the entirety of this test
		wg.Add(1)
		go func() {
			defer GinkgoRecover()
			defer wg.Done()
			for {
				_ = clusterwide.NodeClaimsLaunched(cs.Cluster.Reader)
				if cancelCtx.Err() != nil {
					return
				}
			}
		}()

		// Apply 100 NodeClaims (enough to trigger a DATA RACE)
		for range 100 {
			nodeClaim := test.NodeClaim(v1.NodeClaim{
				Status: v1.NodeClaimStatus{
					ProviderID: test.RandomProviderID(),
				},
			})
			ExpectApplied(ctx, env.Client, nodeClaim)
		}
	})
})

var _ = Describe("Taints", func() {
	var nodeClaim *v1.NodeClaim
	var node *corev1.Node
	BeforeEach(func() {
		instanceType := cloudProvider.InstanceTypeList()[0]
		nodeClaim, node = test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				corev1.LabelInstanceTypeStable: instanceType.Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
			},
		})
	})
	Context("Managed", func() {
		It("should not consider ephemeral taints on a managed node that isn't initialized", func() {
			node.Spec.Taints = []corev1.Taint{
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
				{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
				{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
			}
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(0))
			})
		})
		It("should not consider NodeReadinessController taints on a managed node that isn't initialized", func() {
			node.Spec.Taints = []corev1.Taint{
				{Key: "readiness.k8s.io/some-rule", Effect: corev1.TaintEffectNoSchedule},
				{Key: "readiness.k8s.io/another-rule", Effect: corev1.TaintEffectNoExecute},
			}
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(0))
			})
		})
		It("should consider ephemeral taints on a managed node after the node is initialized", func() {
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)
			ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, node)
			ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

			node = ExpectExists(ctx, env.Client, node)
			node.Spec.Taints = []corev1.Taint{
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
				{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
				{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
			}
			ExpectApplied(ctx, env.Client, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(4))
				g.Expect(view.Taints()).To(ContainElements(
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
					corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
				))
			})
		})
		It("should consider startup taints on a managed node that isn't initialized", func() {
			nodeClaim.Spec.StartupTaints = []corev1.Taint{
				{Key: "taint-key", Value: "taint-value", Effect: corev1.TaintEffectNoSchedule},
				{Key: "taint-key2", Value: "taint-value2", Effect: corev1.TaintEffectNoExecute},
			}
			node.Spec.Taints = []corev1.Taint{
				{Key: "taint-key", Value: "taint-value", Effect: corev1.TaintEffectNoSchedule},
				{Key: "taint-key2", Value: "taint-value2", Effect: corev1.TaintEffectNoExecute},
			}
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(0))
			})
		})
		It("should consider startup taints on a managed node after the node is initialized", func() {
			nodeClaim.Spec.StartupTaints = []corev1.Taint{
				{Key: "taint-key", Value: "taint-value", Effect: corev1.TaintEffectNoSchedule},
				{Key: "taint-key2", Value: "taint-value2", Effect: corev1.TaintEffectNoExecute},
			}
			node.Spec.Taints = []corev1.Taint{
				{Key: "taint-key", Value: "taint-value", Effect: corev1.TaintEffectNoSchedule},
				{Key: "taint-key2", Value: "taint-value2", Effect: corev1.TaintEffectNoExecute},
			}
			node = ExpectLinked(ctx, env.Client, nodeClaim, node)
			ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, node)
			ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(2))
				g.Expect(view.Taints()).To(ContainElements(
					corev1.Taint{Key: "taint-key", Value: "taint-value", Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: "taint-key2", Value: "taint-value2", Effect: corev1.TaintEffectNoExecute},
				))
			})
		})
	})
	Context("Unmanaged", func() {
		It("should consider ephemeral taints on an unmanaged node that isn't initialized", func() {
			node.Spec.Taints = []corev1.Taint{
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
				{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
				{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
			}
			ExpectApplied(ctx, env.Client, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(4))
				g.Expect(view.Taints()).To(ContainElements(
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
					corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
				))
			})
		})
		It("should consider ephemeral taints on an unmanaged node after the node is initialized", func() {
			ExpectApplied(ctx, env.Client, node)
			ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, node)

			node = ExpectExists(ctx, env.Client, node)
			node.Spec.Taints = []corev1.Taint{
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
				{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
				{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
				{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
			}

			ExpectApplied(ctx, env.Client, node)

			expectView(node, func(g Gomega, view nodeclaim.NodeView) {
				g.Expect(view.Taints()).To(HaveLen(4))
				g.Expect(view.Taints()).To(ContainElements(
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: corev1.TaintNodeNotReady, Effect: corev1.TaintEffectNoExecute},
					corev1.Taint{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoSchedule},
					corev1.Taint{Key: cloudproviderapi.TaintExternalCloudProvider, Effect: corev1.TaintEffectNoSchedule, Value: "true"},
				))
			})
		})
	})
})

var _ = Describe("NodeView Capacity", func() {
	It("should include resources.Node in capacity for an initialized node", func() {
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
			},
		})
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)
		ExpectMakeNodesInitialized(ctx, env.Client, env.Clock, node)
		ExpectMakeNodeClaimsInitialized(ctx, env.Client, env.Clock, nodeClaim)

		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			capacity := view.Capacity()

			g.Expect(capacity[resources.Node]).To(Equal(resource.MustParse("1")))
		})
	})
	It("should include resources.Node in capacity for a NodeClaim without a Node", func() {
		nodeClaim := test.NodeClaim(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
			},
		})
		ExpectApplied(ctx, env.Client, nodeClaim)

		view := nodeclaim.ViewOfNodeClaim(ExpectNodeClaimEntryExists(cs, nodeClaim))
		capacity := view.Capacity()

		Expect(capacity[resources.Node]).To(Equal(resource.MustParse("1")))
	})
	It("should include resources.Node in capacity for uninitialized node with NodeClaim", func() {
		nodeClaim, node := test.NodeClaimAndNode(v1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				v1.NodePoolLabelKey:            nodePool.Name,
				corev1.LabelInstanceTypeStable: cloudProvider.InstanceTypeList()[0].Name,
			}},
			Status: v1.NodeClaimStatus{
				ProviderID: test.RandomProviderID(),
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
			},
		})
		// Don't initialize - leave as uninitialized
		node = ExpectLinked(ctx, env.Client, nodeClaim, node)

		expectView(node, func(g Gomega, view nodeclaim.NodeView) {
			capacity := view.Capacity()

			g.Expect(capacity[resources.Node]).To(Equal(resource.MustParse("1")))
		})
	})
})

// ExpectNodeViewCount expects the number of nodes the scheduler reads to compare to count, once it settles.
func ExpectNodeViewCount(comparator string, count int) {
	GinkgoHelper()
	Eventually(func() int {
		c := 0
		for range nodeViews() {
			c++
		}
		return c
	}).Should(BeNumerically(comparator, count))
}

// viewOf returns the view of the node whose Node is node, as ExpectNodeViewExists finds it, and whether there's one.
func viewOf(node *corev1.Node) (nodeclaim.NodeView, bool) {
	for view := range nodeViews() {
		if view.NodeName() == node.Name {
			return view, true
		}
	}
	return nodeclaim.NodeView{}, false
}

// expectView runs check on the view of the node whose Node is node until it passes, since what follows from a write
// settles asynchronously.
func expectView(node *corev1.Node, check func(g Gomega, view nodeclaim.NodeView)) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		view, ok := viewOf(node)
		g.Expect(ok).To(BeTrue(), "expected a node for Node %s in cluster state", node.Name)
		check(g, view)
	}).Should(Succeed())
}

// expectResources expects each of want's resources in got, as ExpectResources compares them, through g.
func expectResources(g Gomega, want, got corev1.ResourceList) {
	for k, v := range want {
		gotV := got[k]
		g.Expect(v.Value()).To(BeNumerically("~", gotV.Value()), "%s", k)
	}
}

// expectViewResources expects what read returns of the node's view to hold want, once it settles.
func expectViewResources(node *corev1.Node, want corev1.ResourceList, read func(nodeclaim.NodeView) corev1.ResourceList) {
	GinkgoHelper()
	expectView(node, func(g Gomega, view nodeclaim.NodeView) { expectResources(g, want, read(view)) })
}

// expectDaemonSetPod expects cluster state's newest pod of the DaemonSet to be pod. Cluster state holds the informer's
// pod, whose TypeMeta the cache sets, so the pods compare without it.
func expectDaemonSetPod(daemonset *appsv1.DaemonSet, pod *corev1.Pod) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		got := daemonSetPod(daemonset)
		g.Expect(got).ToNot(BeNil())
		g.Expect(got.ObjectMeta).To(Equal(pod.ObjectMeta))
		g.Expect(got.Spec).To(Equal(pod.Spec))
	}).Should(Succeed())
}

// daemonSetPod is cluster state's newest pod of the DaemonSet, as a scheduling pass reads it, or nil for none.
func daemonSetPod(daemonset *appsv1.DaemonSet) *corev1.Pod {
	e, ok := cs.DaemonSets.Get(client.ObjectKeyFromObject(daemonset), client.UnsafeDisableDeepCopy)
	if !ok {
		return nil
	}
	return clusterdaemonset.Pod(cs.Pods.Reader, e)
}

// daemonSetPodName is the name of cluster state's newest pod of the DaemonSet, or "" for none.
func daemonSetPodName(daemonset *appsv1.DaemonSet) string {
	if pod := daemonSetPod(daemonset); pod != nil {
		return pod.Name
	}
	return ""
}

// antiAffinityPods are the names of the pods with required anti-affinity cluster state tracks.
func antiAffinityPods() []string {
	var names []string
	clusternode.ForPodsWithAntiAffinity(cs.Nodes.Reader, func(p *corev1.Pod, _ *corev1.Node) bool {
		names = append(names, p.Name)
		return true
	})
	return names
}

// nodeViews are the nodes as the scheduler reads them: each launched NodeClaim's node, and each unmanaged Node.
func nodeViews() iter.Seq[nodeclaim.NodeView] {
	return func(yield func(nodeclaim.NodeView) bool) {
		for _, e := range cs.NodeClaims.List() {
			if nodeclaim.Launched(e) && !yield(nodeclaim.ViewOfNodeClaim(e)) {
				return
			}
		}
		for _, e := range clusternode.UnmanagedNodes(cs.Nodes.Reader) {
			if !yield(nodeclaim.ViewOfNode(e)) {
				return
			}
		}
	}
}

// nodeClaimEntryOf returns the entry of the NodeClaim the Node's owner reference names, as cluster state reads it: the
// Node from the Node store, then the NodeClaim its owner reference names.
func nodeClaimEntryOf(node *corev1.Node) nodeclaim.Entry {
	GinkgoHelper()
	n, ok := cs.Nodes.Get(node.Name)
	Expect(ok).To(BeTrue(), "cluster state holds no Node %s", node.Name)
	e, ok := cs.NodeClaims.Get(clusternode.OwnerNodeClaim(n.Object))
	Expect(ok).To(BeTrue(), "cluster state holds no NodeClaim for Node %s", node.Name)
	return e
}

func hasBufferPods(nodeClaimName string) bool {
	e, _ := cs.NodeClaims.Get(nodeClaimName)
	return nodeclaim.HasBufferPods(e)
}

// blockingStorageClassReader is a reader whose first StorageClass Get closes blocked and waits for release, as a
// resolve of a PVC's driver that's slow, while the PVC is deleted.
type blockingStorageClassReader struct {
	client.Reader
	blocked, release chan struct{}
	once             sync.Once
}

func (r *blockingStorageClassReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*storagev1.StorageClass); ok {
		first := false
		r.once.Do(func() { first = true })
		if first {
			close(r.blocked)
			<-r.release
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}
