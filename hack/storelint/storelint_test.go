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

package storelint_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"

	"sigs.k8s.io/karpenter/hack/storelint"
)

// TestRules checks each rule with a passing and a failing case, on testdata that builds on the real state package,
// controller-runtime and k8s.io/api: where stores are built and pkg/cluster builders called, shared stores added to the
// manager, objects pkg/cluster values share written, node facts read from node entries, controllers registered,
// hydrators written from pkg/controllers, hydrators built outside pkg/cluster and pkg/test, API writes from pkg/cluster,
// spelled-out state types, and SubsetOf values without a generated Equal.
func TestRules(t *testing.T) {
	analysistest.Run(t, module(t), withHeld, "./...")
}

// withHeld runs storelint's rules and the statelint rules of Statelint that follow the objects a store holds, which
// storelint.Shared names pkg/cluster's shared objects to, on one pass, for one run to check the testdata's wants.
var withHeld = &analysis.Analyzer{
	Name:      "withheld",
	Doc:       "runs storelint and statelint's clientwrite, statusconditions and heldwrite, configured with storelint.Shared",
	Requires:  storelint.Analyzer.Requires,
	FactTypes: storelint.Analyzer.FactTypes,
	Run: func(pass *analysis.Pass) (any, error) {
		for _, a := range storelint.Statelint {
			if a.Name == "clientwrite" || a.Name == "statusconditions" || a.Name == "heldwrite" {
				if _, err := a.Run(pass); err != nil {
					return nil, err
				}
			}
		}
		return storelint.Analyzer.Run(pass)
	},
}

// module returns a copy of testdata as the module sigs.k8s.io/karpenter, with Karpenter's own go.mod and go.sum, so it
// loads the modules Karpenter builds with from the module cache. A replace of a relative path is made absolute.
func module(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(analysistest.TestData())); err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(mod), "\n")
	for i, line := range lines {
		if before, after, ok := strings.Cut(line, "=>"); ok {
			if target := strings.TrimSpace(after); strings.HasPrefix(target, "./") || strings.HasPrefix(target, "../") {
				lines[i] = before + "=> " + filepath.Join(root, target)
			}
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(strings.Join(lines, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	sum, err := os.ReadFile(filepath.Join(root, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "go.sum"), sum, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}
