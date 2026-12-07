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

// Package apis stands in for karpenter's API objects, which no store's package declares.
package apis

// Fleet is an object a fleet store holds, with a part of each shape a write can go through.
type Fleet struct {
	Labels     map[string]string
	Spec       FleetSpec
	Conditions []string
}

type FleetSpec struct {
	Taints   []string
	Replicas *int
	Weights  [2]int
	Limits   map[string]int
}

func (p *Fleet) DeepCopy() *Fleet { return &Fleet{} }

func (p *Fleet) SetConditions(c []string) { p.Conditions = c }

func (p *Fleet) SetLabels(l map[string]string) { p.Labels = l }

func (p *Fleet) StatusConditions(observedOnly ...bool) *Conditions { return &Conditions{} }

// Conditions are a Fleet's conditions, which their Set* methods write.
type Conditions struct{}

func (*Conditions) SetTrue(string) {}

func (*Conditions) Get(string) string { return "" }
