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

// Package capacitybuffer holds the CapacityBuffer store, whose buffers the provisioner keeps capacity for, and the
// sources that wake a buffer on the PodTemplate or workload it resolves. See pkg/cluster/AGENTS.md.
package capacitybuffer

//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen .

import (
	"context"
	"iter"

	"github.com/samber/lo"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/awslabs/operatorpkg/state"
	"github.com/awslabs/operatorpkg/state/overlay"

	autoscalingv1beta1 "sigs.k8s.io/karpenter/pkg/apis/autoscaling/v1beta1"
)

// Derived are the fields derived about a CapacityBuffer: none.
//
// +state:derived:store=CapacityBuffer,key=types.NamespacedName,object=*autoscalingv1beta1.CapacityBuffer
type Derived struct{}

// Workload is a workload a buffer's spec.scalableRef names, in the buffer's namespace: its API group, apps for an
// empty one, as lookup.ResolveScalableRef reads it, its kind and its name.
type Workload struct {
	Namespace, Group, Kind, Name string
}

var (
	// ByPodTemplate indexes the buffers by the PodTemplate their spec.podTemplateRef names, in their namespace.
	ByPodTemplate = state.IndexOn(func(key types.NamespacedName, e Entry) []types.NamespacedName {
		if ref := e.Object.Spec.PodTemplateRef; ref != nil {
			return []types.NamespacedName{{Namespace: key.Namespace, Name: ref.Name}}
		}
		return nil
	})
	// ByWorkload indexes the buffers by the workload their spec.scalableRef names.
	ByWorkload = state.IndexOn(func(key types.NamespacedName, e Entry) []Workload {
		if ref := e.Object.Spec.ScalableRef; ref != nil {
			return []Workload{{Namespace: key.Namespace, Group: lo.CoalesceOrEmpty(ref.APIGroup, appsv1.GroupName), Kind: ref.Kind, Name: ref.Name}}
		}
		return nil
	})
)

// New returns the CapacityBuffer store, which follows from, the newest version of each CapacityBuffer: State.RegisterHydrators
// starts it only with the CapacityBuffer feature gate, and from is nil otherwise, so that it holds nothing.
//
// The store is the CapacityBuffers, by namespaced name: an object store, indexed by the PodTemplate (ByPodTemplate) or
// the workload (ByWorkload) each resolves its pod shape from.
//
//storelint:builder
func New(g *state.Gate, from *overlay.Source) *Store {
	return state.NewObjectStore[types.NamespacedName, *autoscalingv1beta1.CapacityBuffer, Derived](from, g,
		state.WithIndex(ByPodTemplate), state.WithIndex(ByWorkload))
}

// WorkloadSources return the sources that wake each buffer of buffers on a change of the PodTemplate (ByPodTemplate)
// or the workload (ByWorkload) it resolves its pod shape from, which no store holds: the manager's informers of
// PodTemplates, Deployments, StatefulSets and ReplicaSets, the workloads woken only on a spec change, which bumps their
// generation, since a status change can't change the shape or the replicas a buffer resolves. The CapacityBuffer
// controller watches them from its Register.
func WorkloadSources(m manager.Manager, buffers Reader) []source.Source {
	toBuffers := func(keys func(client.Object) []reconcile.Request) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request { return keys(o) })
	}
	byWorkload := func(kind string) func(client.Object) []reconcile.Request {
		return func(o client.Object) []reconcile.Request { return OfWorkload(buffers, kind, o) }
	}
	generation := predicate.GenerationChangedPredicate{}
	return []source.Source{
		source.Kind[client.Object](m.GetCache(), &corev1.PodTemplate{}, toBuffers(func(o client.Object) []reconcile.Request { return OfPodTemplate(buffers, o) })),
		source.Kind[client.Object](m.GetCache(), &appsv1.Deployment{}, toBuffers(byWorkload(autoscalingv1beta1.KindDeployment)), generation),
		source.Kind[client.Object](m.GetCache(), &appsv1.StatefulSet{}, toBuffers(byWorkload(autoscalingv1beta1.KindStatefulSet)), generation),
		source.Kind[client.Object](m.GetCache(), &appsv1.ReplicaSet{}, toBuffers(byWorkload(autoscalingv1beta1.KindReplicaSet)), generation),
	}
}

// OfPodTemplate returns the requests of the buffers whose spec.podTemplateRef names the PodTemplate.
func OfPodTemplate(buffers Reader, template client.Object) []reconcile.Request {
	return requests(ByPodTemplate.List(buffers, types.NamespacedName{Namespace: template.GetNamespace(), Name: template.GetName()}, client.UnsafeDisableDeepCopy))
}

// OfWorkload returns the requests of the buffers whose spec.scalableRef names the workload, an apps workload of kind.
func OfWorkload(buffers Reader, kind string, workload client.Object) []reconcile.Request {
	return requests(ByWorkload.List(buffers, Workload{Namespace: workload.GetNamespace(), Group: appsv1.GroupName, Kind: kind, Name: workload.GetName()}, client.UnsafeDisableDeepCopy))
}

// requests are the requests of the buffers' entries.
func requests(entries iter.Seq2[types.NamespacedName, Entry]) []reconcile.Request {
	var out []reconcile.Request
	for key := range entries {
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	return out
}
