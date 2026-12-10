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

	"slices"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/awslabs/operatorpkg/state"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cluster/pod"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	disruptionutils "sigs.k8s.io/karpenter/pkg/utils/disruption"
	podutils "sigs.k8s.io/karpenter/pkg/utils/pod"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

// Usage is what the pods bound to a Node use of it, on the Node's entry and on its NodeClaim's. A pod counts until it's
// terminal or gone.
type Usage struct {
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
	Volumes map[Volume]int // bounded: PVCs the pods per node mount
	// AntiAffinityPods are the pods with required anti-affinity, by key: a persistent map, which a pod's change writes
	// in O(log n) of them.
	AntiAffinityPods state.Map[types.NamespacedName, *corev1.Pod] // bounded: pods per node
}

// Equal returns whether u and o are the same usage: equal counts, and the same maps by reference. A Usage is never
// changed once stored, and a contribution that changes a map writes a new one, so the same maps are the same usage;
// equal ones in new maps compare unequal, which costs only a version.
func (u Usage) Equal(o Usage) bool {
	return u.Pods == o.Pods && u.Terminating == o.Terminating && u.DoNotDisrupt == o.DoNotDisrupt &&
		u.DisruptionCost == o.DisruptionCost && u.HostPorts == o.HostPorts &&
		same(u.Requests, o.Requests) && same(u.Limits, o.Limits) && same(u.DaemonSetRequests, o.DaemonSetRequests) &&
		same(u.DaemonSetLimits, o.DaemonSetLimits) && same(u.Volumes, o.Volumes) && u.AntiAffinityPods == o.AntiAffinityPods
}

// same returns whether two maps are the same one, by reference.
func same(a, b any) bool { return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() }

// Volume is a PersistentVolumeClaim a pod mounts, and its CSI driver.
type Volume struct {
	PVC    types.NamespacedName
	Driver string
}

// podContribution is a pod's contribution to the usage of the Node it's bound to. Each field of the usage is written
// through a shared contribution, but for the host ports, the volumes and the anti-affinity pods, which fold the pod in
// by its key or its PVCs, a shape no shared contribution has. The pod it holds is the key it folds in by, so the zero
// podContribution, which holds none, takes out what prev folded in by prev's pod. Its counts are flags it turns into a
// state.Count as it writes them, which keeps it small: DerivedField keeps one per pod, and a map holds a record over 128
// bytes apart.
type podContribution struct {
	pod            *corev1.Pod
	requests       resources.Resources
	limits         resources.Resources
	disruptionCost state.Sum
	hostPorts      []scheduling.HostPort
	volumes        []Volume
	daemonSet      bool
	terminating    bool
	doNotDisrupt   bool
	antiAffinity   bool
}

// onePod is the count of one pod, which each pod's requests and limits hold, copied into them.
var onePod = *resource.NewQuantity(1, resource.DecimalExponent)

// podContributionOf returns a pod's contribution to its Node. It reads the drivers of the pod's PVCs from its own
// entry's Volumes, which change the pod's entry when one resolves. ctx carries the options that decide a pod's
// disruption cost.
func podContributionOf(ctx context.Context) func(types.NamespacedName, pod.UsageInputs) podContribution {
	return func(_ types.NamespacedName, in pod.UsageInputs) podContribution {
		obj := in.Pod
		// The same as RequestsForPods and LimitsForPods, from one Ceiling, whose lists are new, so they take the pod
		// count in place.
		ceiling := resources.Ceiling(obj)
		requests, limits := ceiling.Requests, ceiling.Limits
		if requests == nil {
			requests = corev1.ResourceList{}
		}
		if limits == nil {
			limits = corev1.ResourceList{}
		}
		requests[corev1.ResourcePods] = onePod
		limits[corev1.ResourcePods] = onePod
		_, doNotDisrupt := obj.Annotations[v1.DoNotDisruptAnnotationKey]
		p := podContribution{
			pod:          obj,
			requests:     resources.Resources(requests),
			limits:       resources.Resources(limits),
			daemonSet:    podutils.IsOwnedByDaemonSet(obj),
			terminating:  podutils.IsTerminating(obj),
			doNotDisrupt: doNotDisrupt,
			hostPorts:    scheduling.GetHostPorts(obj),
			antiAffinity: podutils.HasRequiredPodAntiAffinity(obj),
		}
		for _, claim := range pod.ClaimsOf(obj) {
			driver, _ := in.Volumes.Value.Get(claim)
			p.volumes = append(p.volumes, Volume{PVC: claim, Driver: driver.Driver})
		}
		if !p.daemonSet {
			p.disruptionCost = state.Sum(max(0, disruptionutils.EvictionCost(ctx, obj)))
		}
		return p
	}
}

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

// Update replaces prev's contribution with p's, copying each map at most once. It takes prev's host ports and
// anti-affinity out by prev's pod, and puts p's in by p's, so the zero p removes prev.
func (p podContribution) Update(f Usage, prev podContribution) Usage {
	f.Pods = count(p.pod != nil).Update(f.Pods, count(prev.pod != nil))
	f.Requests = p.requests.UpdateList(f.Requests, prev.requests)
	f.Limits = p.limits.UpdateList(f.Limits, prev.limits)
	f.DaemonSetRequests = p.daemonSetRequests().UpdateList(f.DaemonSetRequests, prev.daemonSetRequests())
	f.DaemonSetLimits = p.daemonSetLimits().UpdateList(f.DaemonSetLimits, prev.daemonSetLimits())
	f.Terminating = count(p.terminating).Update(f.Terminating, count(prev.terminating))
	f.DoNotDisrupt = count(p.doNotDisrupt).Update(f.DoNotDisrupt, count(prev.doNotDisrupt))
	f.DisruptionCost = p.disruptionCost.Update(f.DisruptionCost, prev.disruptionCost)
	// The host ports and volumes are copied only when they move, so that a change of a pod that keeps them, such as a
	// resize, copies neither. The anti-affinity pods are a persistent map, which a pod's change writes in O(log n).
	samePod := p.pod != nil && prev.pod != nil && client.ObjectKeyFromObject(p.pod) == client.ObjectKeyFromObject(prev.pod)
	if (len(prev.hostPorts) > 0 || len(p.hostPorts) > 0) && !(samePod && sameHostPorts(p.hostPorts, prev.hostPorts)) {
		f.HostPorts = lo.TernaryF(f.HostPorts == nil, scheduling.NewHostPortUsage, f.HostPorts.DeepCopy)
		if len(prev.hostPorts) > 0 {
			f.HostPorts.DeletePod(client.ObjectKeyFromObject(prev.pod))
		}
		if len(p.hostPorts) > 0 {
			f.HostPorts.Add(p.pod, p.hostPorts)
		}
	}
	if (len(prev.volumes) > 0 || len(p.volumes) > 0) && !slices.Equal(p.volumes, prev.volumes) {
		f.Volumes = countVolumes(countVolumes(maps.Clone(f.Volumes), prev.volumes, -1), p.volumes, 1)
	}
	if prev.antiAffinity && !(p.antiAffinity && samePod) {
		f.AntiAffinityPods = f.AntiAffinityPods.Delete(client.ObjectKeyFromObject(prev.pod))
	}
	if p.antiAffinity {
		f.AntiAffinityPods = f.AntiAffinityPods.Set(client.ObjectKeyFromObject(p.pod), p.pod)
	}
	return f
}

// sameHostPorts returns whether two pods' host ports are the same.
func sameHostPorts(a, b []scheduling.HostPort) bool {
	return slices.EqualFunc(a, b, func(a, b scheduling.HostPort) bool {
		return a.Port == b.Port && a.Protocol == b.Protocol && a.IP.Equal(b.IP)
	})
}

// countVolumes adds by to the count of each of volumes in counts, which it modifies, and drops the volumes it counts to
// zero.
func countVolumes(counts map[Volume]int, volumes []Volume, by int) map[Volume]int {
	for _, v := range volumes {
		if counts == nil {
			counts = map[Volume]int{}
		}
		if counts[v] += by; counts[v] == 0 {
			delete(counts, v)
		}
	}
	return lo.Ternary(len(counts) == 0, nil, counts)
}

// Covers returns false: nothing reserves against the field, and a hold of it ends only by Release or expiry.
func (podContribution) Covers(podContribution) bool { return false }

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
		sameHostPorts(p.hostPorts, o.hostPorts) && slices.Equal(p.volumes, o.volumes)
}

// podNodeKey is the Node a pod's usage counts on: the Node it's bound to, until it's terminal.
func podNodeKey(_ types.NamespacedName, in pod.UsageInputs) string {
	return lo.Ternary(podutils.IsTerminal(in.Pod), "", in.Pod.Spec.NodeName)
}

// VolumeUsage returns a new Volume usage of the node: its pods' volumes by driver, against the limits of its CSINode's
// drivers.
func (u Usage) VolumeUsage(drivers CSIDrivers) *scheduling.VolumeUsage {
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
	for _, driver := range drivers {
		if driver.Allocatable == nil || driver.Allocatable.Count == nil {
			usage.AddUnbounded(driver.Name)
			continue
		}
		usage.AddLimit(driver.Name, int(*driver.Allocatable.Count))
	}
	return usage
}
