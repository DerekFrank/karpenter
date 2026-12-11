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
// controller-runtime and k8s.io/api: boundary's stores built outside pkg/cluster, API readers held outside the wiring,
// hydrators built and called from pkg/controllers and API writes from pkg/cluster; nodeview's node facts read from node
// entries; and, through Shared, statelint's readonly of objects pkg/cluster values share, and its derived and gate as
// Karpenter's pkg/cluster marks them.
func TestRules(t *testing.T) {
	analysistest.Run(t, module(t), withStatelint, "./...")
}

// TestNames checks the rules' names, which -<rule>=false and a diagnostic's category name.
func TestNames(t *testing.T) {
	var got []string
	for _, a := range storelint.Analyzers {
		got = append(got, a.Name)
	}
	if want := []string{"boundary", "nodeview"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("rules are %v, want %v", got, want)
	}
}

// statelintRules are the statelint rules withStatelint runs: those that need no SSA.
var statelintRules = map[string]bool{"readonly": true, "derived": true, "gate": true}

// withStatelint runs storelint's rules and statelintRules of Statelint, configured with storelint.Shared, on one pass,
// for one run to check the testdata's wants.
var withStatelint = &analysis.Analyzer{
	Name:     "withstatelint",
	Doc:      "runs storelint and statelint's readonly, derived and gate, configured with storelint.Shared",
	Requires: storelint.Analyzer.Requires,
	FactTypes: func() []analysis.Fact {
		facts := storelint.Analyzer.FactTypes
		for _, a := range storelint.Statelint {
			if statelintRules[a.Name] {
				facts = append(facts, a.FactTypes...)
			}
		}
		return facts
	}(),
	Run: func(pass *analysis.Pass) (any, error) {
		for _, a := range storelint.Statelint {
			if statelintRules[a.Name] {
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
