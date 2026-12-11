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

package resources

import (
	"maps"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	resourcehelper "k8s.io/component-helpers/resource"

	"sigs.k8s.io/karpenter/pkg/utils/pretty"
)

var Node = v1.ResourceName("nodes")

// RequestsForPods returns the total resources of a variadic list of podspecs.
func RequestsForPods(pods ...*v1.Pod) v1.ResourceList {
	var resources []v1.ResourceList
	for _, pod := range pods {
		resources = append(resources, Ceiling(pod).Requests)
	}
	merged := Merge(resources...)
	merged[v1.ResourcePods] = *resource.NewQuantity(int64(len(pods)), resource.DecimalExponent)
	return merged
}

// LimitsForPods returns the total resources of a variadic list of podspecs
//
// Deprecated: unused by Karpenter and will be removed in v1.18.
func LimitsForPods(pods ...*v1.Pod) v1.ResourceList {
	var resources []v1.ResourceList
	for _, pod := range pods {
		resources = append(resources, Ceiling(pod).Limits)
	}
	merged := Merge(resources...)
	merged[v1.ResourcePods] = *resource.NewQuantity(int64(len(pods)), resource.DecimalExponent)
	return merged
}

// Merge the resources from the variadic into a single v1.ResourceList
func Merge(resources ...v1.ResourceList) v1.ResourceList {
	if len(resources) == 0 {
		return v1.ResourceList{}
	}
	result := make(v1.ResourceList, len(resources[0]))
	for _, resourceList := range resources {
		for resourceName, quantity := range resourceList {
			current := result[resourceName]
			current.Add(quantity)
			result[resourceName] = current
		}
	}
	return result
}

// MergeInto sums the resources from src into dest, modifying dest. If you need to repeatedly sum
// multiple resource lists, it allocates less to continually sum into an existing list as opposed to
// constructing a new one for each sum like Merge
func MergeInto(dest v1.ResourceList, src v1.ResourceList) v1.ResourceList {
	if dest == nil {
		sz := len(src)
		dest = make(v1.ResourceList, sz)
	}
	for resourceName, quantity := range src {
		current := dest[resourceName]
		current.Add(quantity)
		dest[resourceName] = current
	}
	return dest
}

func Subtract(lhs, rhs v1.ResourceList) v1.ResourceList {
	result := make(v1.ResourceList, len(lhs))
	for k, v := range lhs {
		result[k] = v.DeepCopy()
	}
	for resourceName := range lhs {
		current := lhs[resourceName]
		if rhsValue, ok := rhs[resourceName]; ok {
			current.Sub(rhsValue)
		}
		result[resourceName] = current
	}
	return result
}

// SubtractFrom subtracts the src v1.ResourceList from the dest v1.ResourceList in-place
func SubtractFrom(dest v1.ResourceList, src v1.ResourceList) {
	if dest == nil {
		sz := len(src)
		dest = make(v1.ResourceList, sz)
	}
	for resourceName, quantity := range src {
		current := dest[resourceName]
		current.Sub(quantity)
		dest[resourceName] = current
	}
}

// Ceiling computes the effective resource requirements for a given Pod,
// using the same logic as the scheduler. When InPlacePodVerticalScaling is enabled,
// this returns max(spec.requests, status.allocatedResources) to reflect what the
// kubelet actually holds during active resize transitions.
func Ceiling(pod *v1.Pod) v1.ResourceRequirements {
	// A pod whose status holds what its spec requests, as one that's not resizing does, requests its spec: the status
	// resources only raise what the spec requests, so the spec's requests alone, which aggregate once rather than three
	// times, are the same.
	return v1.ResourceRequirements{
		Requests: resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{UseStatusResources: !statusRequestsSpec(pod)}),
		Limits:   resourcehelper.PodLimits(pod, resourcehelper.PodResourcesOptions{}),
	}
}

// statusRequestsSpec returns whether the requests PodRequests reads of each container's status, its actuated and its
// allocated resources, are each equal to the container's spec requests, and the pod's resize isn't infeasible, which
// PodRequests reads its status alone for. PodRequests with UseStatusResources is then the maximum of three equal sums,
// which is the spec's.
func statusRequestsSpec(pod *v1.Pod) bool {
	if len(pod.Status.ContainerStatuses) == 0 && len(pod.Status.InitContainerStatuses) == 0 {
		return !resourcehelper.IsPodResizeInfeasible(pod)
	}
	for _, containers := range [][]v1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for i := range containers {
			c := &containers[i]
			cs := containerStatus(pod, c.Name)
			if cs == nil {
				continue
			}
			if cs.AllocatedResources != nil && !equalLists(cs.AllocatedResources, c.Resources.Requests) {
				return false
			}
			if cs.Resources != nil && cs.Resources.Requests != nil && !equalLists(cs.Resources.Requests, c.Resources.Requests) {
				return false
			}
		}
	}
	return !resourcehelper.IsPodResizeInfeasible(pod)
}

// containerStatus returns the status of the pod's container named name, as PodRequests finds it.
func containerStatus(pod *v1.Pod, name string) *v1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	for i := range pod.Status.InitContainerStatuses {
		if pod.Status.InitContainerStatuses[i].Name == name {
			return &pod.Status.InitContainerStatuses[i]
		}
	}
	return nil
}

// equalLists returns whether a and b hold equal quantities of the same resources.
func equalLists(a, b v1.ResourceList) bool {
	return maps.EqualFunc(a, b, func(x, y resource.Quantity) bool { return x.Cmp(y) == 0 })
}

// RequestsForSpec computes the effective resource requests for a PodSpec using
// standard Kubernetes scheduling semantics (KEP-753 sidecar-aware).
func RequestsForSpec(spec *v1.PodSpec) v1.ResourceList {
	return resourcehelper.PodRequests(&v1.Pod{Spec: *spec}, resourcehelper.PodResourcesOptions{})
}

// MaxResources returns the maximum quantities for a given list of resources.
// Quantity structs in the list returned are only safe to mutate if Quantity.d.Dec == nil
func MaxResources(resources ...v1.ResourceList) v1.ResourceList {
	resourceList := v1.ResourceList{}
	for _, resource := range resources {
		for resourceName, quantity := range resource {
			if value, ok := resourceList[resourceName]; !ok || quantity.Cmp(value) > 0 {
				resourceList[resourceName] = quantity
			}
		}
	}
	return resourceList
}

// MinResources returns the minimum quantities for resources present in all lists (intersection of resources)
// Ex: MinResources({cpu: 1}, {cpu: 2, gpu: 1}) = {cpu: 1}.
// Quantity structs in the list returned are only safe to mutate if Quantity.d.Dec == nil
func MinResources(resources ...v1.ResourceList) v1.ResourceList {
	if len(resources) == 0 {
		return v1.ResourceList{}
	}

	// Start with a copy of the first list's keys, but just copy the Quantity values
	// Safe since we never mutate them
	resourceList := make(v1.ResourceList, len(resources[0]))
	maps.Copy(resourceList, resources[0])

	for _, rl := range resources[1:] {
		for resourceName, quantity := range resourceList {
			if rlQuantity, exists := rl[resourceName]; exists {
				if rlQuantity.Cmp(quantity) < 0 {
					resourceList[resourceName] = rlQuantity
				}
			} else {
				delete(resourceList, resourceName)
			}
		}
	}
	return resourceList
}

// Quantity parses the string value into a *Quantity
func Quantity(value string) *resource.Quantity {
	r := resource.MustParse(value)
	return &r
}

// IsZero implements r.IsZero(). This method is provided to make some code a bit cleaner as the Quantity.IsZero() takes
// a pointer receiver and map index expressions aren't addressable, so it can't be called directly.
func IsZero(r resource.Quantity) bool {
	return r.IsZero()
}

func Cmp(lhs resource.Quantity, rhs resource.Quantity) int {
	return lhs.Cmp(rhs)
}

// Fits returns true if the candidate set of resources is less than or equal to the total set of resources.
func Fits(candidate, total v1.ResourceList) bool {
	// If any of the total resource values are negative then the resource will never fit
	for _, quantity := range total {
		if Cmp(*resource.NewScaledQuantity(0, resource.Kilo), quantity) > 0 {
			return false
		}
	}
	for resourceName, quantity := range candidate {
		if Cmp(quantity, total[resourceName]) > 0 {
			return false
		}
	}
	return true
}

// String returns a string version of the resource list suitable for presenting in a log
func String(list v1.ResourceList) string {
	if len(list) == 0 {
		return "{}"
	}
	return pretty.Concise(list)
}

// Resources is a contribution of a resource list to a field that sums every source's, such as a NodeClaim's capacity
// to its CapacityQuotas' usage: a field of its own type, so that it can be held (+state:holds), or, through UpdateList,
// a ResourceList field. The field drops the resources it sums to zero, and is nil once they all are. The zero Resources
// contributes nothing, so its Update takes prev out.
type Resources v1.ResourceList

// Update returns a new f with r in place of prev, or f itself if r and prev are equal.
func (r Resources) Update(f Resources, prev Resources) Resources {
	return Resources(r.UpdateList(v1.ResourceList(f), prev))
}

// UpdateList is Update of a ResourceList field.
func (r Resources) UpdateList(f v1.ResourceList, prev Resources) v1.ResourceList {
	if r.Equal(prev) {
		return f
	}
	sum := Merge(f, v1.ResourceList(r))
	SubtractFrom(sum, v1.ResourceList(prev))
	return nonzero(sum)
}

// Equal returns whether r and o hold equal quantities of the same resources, an empty list being equal to nil.
// Covers returns whether the real resources count launched capacity, a resource besides the one Node every node's
// contribution carries, such as a NodeClaim's status.capacity once it has launched, which counts in place of the most
// it could launch with; or nothing at all, as a NodeClaim that's deleting does, which never will. A capacity of Node
// alone, which no provider reports, reads as uncounted.
func (r Resources) Covers(Resources) bool {
	_, node := r[Node]
	n := 0
	if node {
		n = 1
	}
	return len(r) == 0 || len(r) > n
}

func (r Resources) Equal(o Resources) bool {
	return maps.EqualFunc(r, o, func(x, y resource.Quantity) bool { return x.Cmp(y) == 0 })
}

// nonzero drops list's zero quantities in place, and returns nil for a list that is all zero.
func nonzero(list v1.ResourceList) v1.ResourceList {
	for name, q := range list {
		if q.IsZero() {
			delete(list, name)
		}
	}
	if len(list) == 0 {
		return nil
	}
	return list
}
