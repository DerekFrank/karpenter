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
	"slices"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/state"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
	volumeutil "sigs.k8s.io/karpenter/pkg/utils/volume"
)

// NodeUsage is what the pods bound to a Node use of it, and the volumes its CSINode can attach, on the Node's entry and
// on its NodeClaim's. A pod counts until it's terminal or gone.
type NodeUsage struct {
	Pods int
	// Terminating counts the pods being deleted, which no longer reschedule, and DoNotDisrupt the pods with the
	// do-not-disrupt annotation, which block the node's disruption.
	Terminating  int
	DoNotDisrupt int

	Requests          corev1.ResourceList // bounded: resource names
	Limits            corev1.ResourceList // bounded: resource names
	DaemonSetRequests corev1.ResourceList // bounded: resource names
	DaemonSetLimits   corev1.ResourceList // bounded: resource names
	// DisruptionCost sums the eviction costs of the non-DaemonSet pods with a positive cost.
	DisruptionCost float64
	HostPorts      *scheduling.HostPortUsage
	// Volumes counts the pods that mount each PersistentVolumeClaim, by the PVC and its CSI driver, which limits the
	// volumes a node attaches. A PVC whose driver isn't resolved yet has no driver until the PVC store resolves it.
	Volumes map[volume]int // bounded: PVCs the pods per node mount
	// AntiAffinityPods are the pods with required anti-affinity.
	AntiAffinityPods map[types.NamespacedName]*corev1.Pod // bounded: pods per node
	// CSIDrivers are the drivers of the Node's CSINode, contributed by the CSINode store, which limit the volumes the
	// Node attaches.
	CSIDrivers []storagev1.CSINodeDriver // bounded: CSI drivers per node
}

// volume is a PersistentVolumeClaim a pod mounts, and its CSI driver.
type volume struct {
	PVC    types.NamespacedName
	Driver string
}

// podContribution is a pod's contribution to the usage of the Node it's bound to. Each field of the usage is written
// through a shared contribution, but for the host ports, the volumes and the anti-affinity pods, which fold the pod in
// by its key or its PVCs, a shape no shared contribution has. Its counts are flags it turns into a state.Count as it
// writes them, which keeps it small: Derive keeps one per pod, and a map holds a record over 128 bytes apart.
type podContribution struct {
	pod            *corev1.Pod
	requests       resources.Resources
	limits         resources.Resources
	disruptionCost state.Sum
	hostPorts      []scheduling.HostPort
	volumes        []volume
	daemonSet      bool
	terminating    bool
	doNotDisrupt   bool
	antiAffinity   bool
}

// podContributionOf returns a pod's contribution to its Node. It reads the drivers of the pod's PVCs from pvcs, and its
// Derive's Reads recomputes the pod when one resolves. ctx carries the options that decide a pod's disruption cost.
func podContributionOf(ctx context.Context, pvcs *PVCs) func(types.NamespacedName, PodEntry) podContribution {
	return func(_ types.NamespacedName, e PodEntry) podContribution {
		pod := e.Object
		// The same as RequestsForPods and LimitsForPods, from one Ceiling.
		ceiling := resources.Ceiling(pod)
		requests, limits := resources.Merge(ceiling.Requests), resources.Merge(ceiling.Limits)
		requests[corev1.ResourcePods] = *resource.NewQuantity(1, resource.DecimalExponent)
		limits[corev1.ResourcePods] = *resource.NewQuantity(1, resource.DecimalExponent)
		_, doNotDisrupt := pod.Annotations[v1.DoNotDisruptAnnotationKey]
		p := podContribution{
			pod:          pod,
			requests:     resources.Resources(requests),
			limits:       resources.Resources(limits),
			daemonSet:    podutils.IsOwnedByDaemonSet(pod),
			terminating:  podutils.IsTerminating(pod),
			doNotDisrupt: doNotDisrupt,
			hostPorts:    scheduling.GetHostPorts(pod),
			antiAffinity: podutils.HasRequiredPodAntiAffinity(pod),
		}
		for _, v := range pod.Spec.Volumes {
			if name := volumeutil.PersistentVolumeClaimName(pod, v); name != "" {
				pvc := types.NamespacedName{Namespace: pod.Namespace, Name: name}
				p.volumes = append(p.volumes, volume{PVC: pvc, Driver: pvcs.driver(pvc)})
			}
		}
		if !p.daemonSet {
			p.disruptionCost = state.Sum(max(0, disruptionutils.EvictionCost(ctx, pod)))
		}
		return p
	}
}

// usageField is the field of a Node's entry a pod contributes to.
func usageField(d *NodeDerived) *NodeUsage { return &d.Usage }

// count is one for a flag that's set.
func count(set bool) state.Count { return lo.Ternary[state.Count](set, 1, 0) }

// daemonSetRequests and daemonSetLimits are what a DaemonSet's pod contributes to DaemonSetRequests and
// DaemonSetLimits.
func (p podContribution) daemonSetRequests() resources.Resources {
	return lo.Ternary(p.daemonSet, p.requests, nil)
}

func (p podContribution) daemonSetLimits() resources.Resources {
	return lo.Ternary(p.daemonSet, p.limits, nil)
}

// Update replaces prev's contribution with p's, copying each map at most once.
func (p podContribution) Update(f NodeUsage, prev podContribution) NodeUsage {
	f.Pods = count(p.pod != nil).Update(f.Pods, count(prev.pod != nil))
	f.Requests = p.requests.Update(f.Requests, prev.requests)
	f.Limits = p.limits.Update(f.Limits, prev.limits)
	f.DaemonSetRequests = p.daemonSetRequests().Update(f.DaemonSetRequests, prev.daemonSetRequests())
	f.DaemonSetLimits = p.daemonSetLimits().Update(f.DaemonSetLimits, prev.daemonSetLimits())
	f.Terminating = count(p.terminating).Update(f.Terminating, count(prev.terminating))
	f.DoNotDisrupt = count(p.doNotDisrupt).Update(f.DoNotDisrupt, count(prev.doNotDisrupt))
	f.DisruptionCost = p.disruptionCost.Update(f.DisruptionCost, prev.disruptionCost)
	key := client.ObjectKeyFromObject(p.pod)
	if len(prev.hostPorts) > 0 || len(p.hostPorts) > 0 {
		f.HostPorts = lo.TernaryF(f.HostPorts == nil, scheduling.NewHostPortUsage, f.HostPorts.DeepCopy)
		f.HostPorts.DeletePod(key)
		if len(p.hostPorts) > 0 {
			f.HostPorts.Add(p.pod, p.hostPorts)
		}
	}
	if len(prev.volumes) > 0 || len(p.volumes) > 0 {
		f.Volumes = countVolumes(countVolumes(maps.Clone(f.Volumes), prev.volumes, -1), p.volumes, 1)
	}
	if prev.antiAffinity || p.antiAffinity {
		f.AntiAffinityPods = maps.Clone(f.AntiAffinityPods)
		delete(f.AntiAffinityPods, key)
		if p.antiAffinity {
			f.AntiAffinityPods = lo.Assign(f.AntiAffinityPods, map[types.NamespacedName]*corev1.Pod{key: p.pod})
		}
		f.AntiAffinityPods = lo.Ternary(len(f.AntiAffinityPods) == 0, nil, f.AntiAffinityPods)
	}
	return f
}

func (p podContribution) Delete(f NodeUsage) NodeUsage {
	f.Pods = count(p.pod != nil).Delete(f.Pods)
	f.Requests = p.requests.Delete(f.Requests)
	f.Limits = p.limits.Delete(f.Limits)
	f.DaemonSetRequests = p.daemonSetRequests().Delete(f.DaemonSetRequests)
	f.DaemonSetLimits = p.daemonSetLimits().Delete(f.DaemonSetLimits)
	f.Terminating = count(p.terminating).Delete(f.Terminating)
	f.DoNotDisrupt = count(p.doNotDisrupt).Delete(f.DoNotDisrupt)
	f.DisruptionCost = p.disruptionCost.Delete(f.DisruptionCost)
	key := client.ObjectKeyFromObject(p.pod)
	if len(p.hostPorts) > 0 {
		f.HostPorts = f.HostPorts.DeepCopy()
		f.HostPorts.DeletePod(key)
	}
	if len(p.volumes) > 0 {
		f.Volumes = countVolumes(maps.Clone(f.Volumes), p.volumes, -1)
	}
	if p.antiAffinity {
		f.AntiAffinityPods = maps.Clone(f.AntiAffinityPods)
		delete(f.AntiAffinityPods, key)
		f.AntiAffinityPods = lo.Ternary(len(f.AntiAffinityPods) == 0, nil, f.AntiAffinityPods)
	}
	return f
}

// countVolumes adds by to the count of each of volumes in counts, which it modifies, and drops the volumes it counts to
// zero.
func countVolumes(counts map[volume]int, volumes []volume, by int) map[volume]int {
	for _, v := range volumes {
		if counts == nil {
			counts = map[volume]int{}
		}
		if counts[v] += by; counts[v] == 0 {
			delete(counts, v)
		}
	}
	return lo.Ternary(len(counts) == 0, nil, counts)
}

// Equal reports whether Update would leave the fields the same with either contribution.
func (p podContribution) Equal(o podContribution) bool {
	if (p.pod == nil) != (o.pod == nil) || (p.pod != nil && client.ObjectKeyFromObject(p.pod) != client.ObjectKeyFromObject(o.pod)) {
		return false
	}
	// A pod with required anti-affinity holds itself in the fields.
	if p.antiAffinity && p.pod != o.pod {
		return false
	}
	return p.daemonSet == o.daemonSet && p.antiAffinity == o.antiAffinity && p.disruptionCost == o.disruptionCost &&
		p.terminating == o.terminating && p.doNotDisrupt == o.doNotDisrupt &&
		p.requests.Equal(o.requests) && p.limits.Equal(o.limits) &&
		slices.EqualFunc(p.hostPorts, o.hostPorts, func(a, b scheduling.HostPort) bool {
			return a.Port == b.Port && a.Protocol == b.Protocol && a.IP.Equal(b.IP)
		}) &&
		slices.Equal(p.volumes, o.volumes)
}

// podNodeKey is the Node a pod's usage counts on: the Node it's bound to, until it's terminal.
func podNodeKey(_ types.NamespacedName, e PodEntry) string {
	return lo.Ternary(podutils.IsTerminal(e.Object), "", e.Object.Spec.NodeName)
}

// volumeUsage returns a new volume usage of the node: its pods' volumes by driver, against its CSINode's limits.
func (u NodeUsage) volumeUsage() *scheduling.VolumeUsage {
	usage := scheduling.NewVolumeUsage()
	if len(u.Volumes) > 0 {
		volumes := scheduling.Volumes{}
		for v := range u.Volumes {
			if v.Driver != "" {
				volumes.Add(v.Driver, v.PVC.String())
			}
		}
		usage.Insert(volumes)
	}
	for _, driver := range u.CSIDrivers {
		if driver.Allocatable == nil || driver.Allocatable.Count == nil {
			usage.AddUnbounded(driver.Name)
			continue
		}
		usage.AddLimit(driver.Name, int(*driver.Allocatable.Count))
	}
	return usage
}
