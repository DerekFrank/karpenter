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

// Package once records that a builder of a pkg/cluster subpackage built its field's DerivedField, for the builders a
// controller calls from its Register, such as clusterwide.Store.DeriveNodeHealth.
package once

import (
	"fmt"
	"sync"
)

// Built records that a builder built its field's DerivedField, so that a second call, a second controller counting the
// field by its own policy, panics naming the field rather than replace or double the first's counts.
type Built struct {
	mu    sync.Mutex
	built bool
}

// Build panics, naming field, if it's been called before.
func (b *Built) Build(field string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.built {
		panic(fmt.Sprintf("%s is already derived: its builder was called twice on the same State", field))
	}
	b.built = true
}
