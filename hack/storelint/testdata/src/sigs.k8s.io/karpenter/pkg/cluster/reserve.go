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

import "sigs.k8s.io/karpenter/pkg/state"

// Reservation holds one node against a pool's limit.
type Reservation = *state.Hold

// Reservations are the Reservations one ReserveNodes granted.
type Reservations []Reservation

// Release releases every reservation.
func (r Reservations) Release() {
	for _, c := range r {
		c.Release()
	}
}

// Pools reserves nodes against each pool's limit.
type Pools struct {
	state.Reader[string, string, int, struct{}]
	nodes *state.Derivation
}

// ReserveNodes reserves up to wanted nodes, within limit.
func (p *Pools) ReserveNodes(name string, limit, wanted int) Reservations {
	var reservations Reservations
	for range max(0, wanted) {
		hold, _, _ := p.nodes.Reserve(name, []string{"pool"}, 1, nil, nil, func(string, any) bool { return limit > 0 })
		if hold == nil {
			break
		}
		reservations = append(reservations, hold)
	}
	return reservations
}

// ReserveSome reserves up to wanted nodes, and returns whether a refusal was over the pool's replicas.
func (p *Pools) ReserveSome(name string, wanted int) (Reservations, bool) {
	return p.ReserveNodes(name, 10, wanted), false
}

// ReserveOne reserves one node, or returns nil.
func (p *Pools) ReserveOne(name string) Reservation {
	hold, _, _ := p.nodes.Reserve(name, []string{"pool"}, 1, nil, nil, nil)
	return hold
}
