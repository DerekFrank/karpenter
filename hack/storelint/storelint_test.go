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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"sigs.k8s.io/karpenter/hack/storelint"
)

// TestRules checks each rule with a passing and a failing case, on testdata that builds on the real state package,
// controller-runtime and k8s.io/api: where stores are built and pkg/cluster builders called, shared stores added to the
// manager, objects pkg/cluster values share written, node facts read from node entries, controllers registered,
// hydrators written from pkg/controllers, hydrators built outside pkg/cluster and pkg/test, API writes from pkg/cluster, HoldableFields claimed by two packages,
// spelled-out state types, and SubsetOf values without a generated Equal.
func TestRules(t *testing.T) {
	analysistest.Run(packageFacts{t}, module(t), storelint.Analyzer, "./...")
}

// packageFacts is a t that ignores the package facts holdsclaim exports, which a want can't name: they're checked
// through the diagnostics reported from them.
type packageFacts struct{ *testing.T }

func (t packageFacts) Errorf(format string, args ...any) {
	if msg := fmt.Sprintf(format, args...); !strings.Contains(msg, "unexpected fact: {package ") {
		t.Error(msg)
	}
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
