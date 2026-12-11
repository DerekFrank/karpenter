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

// Command storelint runs Karpenter's storelint rules together with operatorpkg's statelint rules, an analyzer each,
// which -<rule>=false turns off, then statelint's derived check of every package's derived fields, which only the
// whole program shows: go run ./hack/storelint/cmd ./...
package main

import (
	"slices"

	"github.com/awslabs/operatorpkg/state/lint"

	"sigs.k8s.io/karpenter/hack/storelint"
)

func main() { lint.Main(slices.Concat(storelint.Statelint, storelint.Analyzers)...) }
