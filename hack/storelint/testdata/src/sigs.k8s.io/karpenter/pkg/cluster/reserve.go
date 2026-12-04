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
type Reservation = *state.Claim[int]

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
	claims *state.Earmark[int]
}

// ReserveNodes reserves up to wanted nodes, within limit: wanted is its n.
func (p *Pools) ReserveNodes(name string, limit, wanted int) Reservations { // want ReserveNodes:"reserveCount"
	return p.claims.Reserve(name, max(0, wanted), 1, nil, func(any) bool { return limit > 0 })
}

// ReserveSome reserves up to wanted nodes, and returns whether a refusal was over the pool's replicas.
func (p *Pools) ReserveSome(name string, wanted int) (Reservations, bool) { // want ReserveSome:"reserveCount"
	return p.ReserveNodes(name, 10, wanted), false
}

// ReserveOne reserves one node, or returns nil.
func (p *Pools) ReserveOne(name string) Reservation {
	claims := p.claims.Reserve(name, 1, 1, nil, nil)
	if len(claims) == 0 {
		return nil
	}
	return claims[0]
}

// reserveShortfall reserves what the pool lacks of wanted, by a read outside Reserve.
func (p *Pools) reserveShortfall(name string, wanted int) Reservation { // want reserveShortfall:"reserveCount"
	e, _ := p.Get(name)
	claims := p.claims.Reserve(name, wanted-e.Derived, 1, nil, nil) // want `the n of Reserve is computed from a store read \(the Get at line 61\)`
	if len(claims) == 0 {
		return nil
	}
	return claims[0]
}
