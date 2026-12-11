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

// Package karpenter holds the project's one state-gen run, which `go generate ./...` makes.
package karpenter

// One state-gen run writes every package's zz_generated.state.go, as a run of each would, and removes a package's
// stale one once it has no markers, loading the packages once. test/suites isn't given: its packages have only
// _test.go files, which state-gen doesn't read and rejects as having no Go files.
//go:generate go run github.com/awslabs/operatorpkg/state/cmd/state-gen ./pkg/... ./kwok/... ./hack/... ./dra-kwok-driver/... ./test/pkg/...
