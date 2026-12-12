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

// Package storelint checks Karpenter's layout of the state github.com/awslabs/operatorpkg/state holds: the rules that
// name pkg/cluster and pkg/controllers. The rules that hold for any user of the state package are operatorpkg's
// statelint (github.com/awslabs/operatorpkg/state/lint), which cmd runs alongside. Each rule is an analyzer of its own,
// in Analyzers, and Analyzer runs them all:
//
//   - boundary: pkg/cluster owns the state and the API server's reads, and controllers own its writes. Outside
//     pkg/cluster and tests, nothing builds a store, a Deriver, an Issuer, a Notetaker or an index. Outside pkg/cluster, pkg/operator,
//     the wiring (pkg/controllers' controllers.go, kwok/), pkg/test, test/ and hack/, no non-test declaration holds
//     what reads the API server: a client.Client, a client.Reader, a cache, anything with a client.Reader's List, or
//     a field indexer, but a Deprecated helper kept for the providers. Outside pkg/cluster, pkg/test and tests,
//     nothing constructs a hydrator, a type marked //storelint:hydrator, and pkg/controllers, tests included, never
//     calls one, nor a store's Feed: a controller writes cluster state only through the Writers it is handed. And
//     pkg/cluster makes no API writes, publishes no events, and takes no client or recorder that could.
//   - nodeview: outside pkg/cluster, a node fact NodeView owns is read through the NodeView, not from a node entry.
//
// An object a pkg/cluster value shares with a store, such as a NodeClaim entry's Derived.Linked.Node, a NodeView's
// NodeClaim() or Node(), or an entry a pkg/cluster function returns, is neither passed to a client write nor written
// through: Shared names them to statelint's readonly, which Statelint, the statelint rules cmd runs, follows.
//
// A controller of pkg/controllers registers with a manager whose GetClient, GetAPIReader, GetCache and GetFieldIndexer
// panic, and with GetCache a builder's For, Owns and Watches: controllers.NewControllers wraps each.
package storelint

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

const (
	statePkg       = "github.com/awslabs/operatorpkg/state"
	overlayPkg     = statePkg + "/overlay"
	karpenterPkg   = "sigs.k8s.io/karpenter"
	clusterPkg     = karpenterPkg + "/pkg/cluster"
	controllersPkg = karpenterPkg + "/pkg/controllers"
	testPkg        = karpenterPkg + "/pkg/test"
	nodePkg        = clusterPkg + "/node"
	nodeClaimPkg   = clusterPkg + "/nodeclaim"
	clientPkg      = "sigs.k8s.io/controller-runtime/pkg/client"
	eventsPkg      = karpenterPkg + "/pkg/events"
	// generatedFile is the file the state generator writes a package's aliases, Fields and Equals to.
	generatedFile = "zz_generated.state.go"
)

// checker is what a rule checks a package with.
type checker struct {
	pass *analysis.Pass
	in   *inspector.Inspector
	rule string
}

// reportf reports a diagnostic of the checker's rule at pos.
func (c *checker) reportf(pos token.Pos, format string, args ...any) {
	c.pass.Report(analysis.Diagnostic{Pos: pos, Category: c.rule, Message: fmt.Sprintf(format, args...)})
}

// rule is one of the package's rules: its analyzer's name, what it checks, the facts it exports, and its checks.
type rule struct {
	name, doc string
	facts     []analysis.Fact
	checks    []func(*checker)
}

var rules = []rule{
	{name: "boundary", doc: "reports state built, the API server read or a hydrator used outside pkg/cluster, or an API write in it", facts: []analysis.Fact{new(hydrator)}, checks: []func(*checker){checkBuildSites, checkReadClients, checkHydrators, checkClusterIO}},
	{name: "nodeview", doc: "reports a node fact NodeView owns read straight from a node entry outside pkg/cluster", checks: []func(*checker){checkNodeEntryFields}},
}

// Analyzers are the package's rules, an analyzer each.
var Analyzers = func() []*analysis.Analyzer {
	out := make([]*analysis.Analyzer, len(rules))
	for i, r := range rules {
		out[i] = &analysis.Analyzer{
			Name:      r.name,
			Doc:       r.doc,
			Requires:  []*analysis.Analyzer{inspect.Analyzer},
			FactTypes: r.facts,
			Run:       func(pass *analysis.Pass) (any, error) { return nil, runRules(pass, r) },
		}
	}
	return out
}()

// Analyzer runs every rule of the package.
var Analyzer = &analysis.Analyzer{
	Name:     "storelint",
	Doc:      "checks Karpenter's layout of cluster state: that pkg/cluster alone builds it and reads the API server, controllers alone write the API server, and node facts are read through their NodeView",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	FactTypes: func() []analysis.Fact {
		var out []analysis.Fact
		for _, r := range rules {
			out = append(out, r.facts...)
		}
		return out
	}(),
	Run: func(pass *analysis.Pass) (any, error) { return nil, runRules(pass, rules...) },
}

func runRules(pass *analysis.Pass, rs ...rule) error {
	in := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	for _, r := range rs {
		for _, check := range r.checks {
			check(&checker{pass: pass, in: in, rule: r.name})
		}
	}
	return nil
}

// inCluster returns whether path is pkg/cluster or one of its subpackages, which hold the shared state.
func inCluster(path string) bool {
	return path == clusterPkg || strings.HasPrefix(path, clusterPkg+"/")
}

// inControllers returns whether path is pkg/controllers or one of its subpackages.
func inControllers(path string) bool {
	return path == controllersPkg || strings.HasPrefix(path, controllersPkg+"/")
}

// inTestHelpers returns whether path is pkg/test or one of its subpackages, whose helpers build the hydrators a spec
// drives.
func inTestHelpers(path string) bool {
	return path == testPkg || strings.HasPrefix(path, testPkg+"/")
}

// inState returns whether path is the state package or one of its subpackages.
func inState(path string) bool {
	return path == statePkg || strings.HasPrefix(path, statePkg+"/")
}

// pkgPath returns the path of pkg, without the test variant's suffix.
func pkgPath(pkg *types.Package) string { return strings.TrimSuffix(pkg.Path(), "_test") }

func isTest(pass *analysis.Pass, pos token.Pos) bool {
	f := pass.Fset.File(pos)
	return f != nil && strings.HasSuffix(f.Name(), "_test.go")
}

// isGenerated returns whether pos is in the state generator's file.
func isGenerated(fset *token.FileSet, pos token.Pos) bool {
	f := fset.File(pos)
	return f != nil && strings.HasSuffix(f.Name(), "/"+generatedFile)
}

// named returns whether t, or what it points to, is a named type of pkg called name, or of any name if name is empty.
func named(t types.Type, pkg, name string) bool {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	n, ok := types.Unalias(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil {
		return false
	}
	return n.Obj().Pkg().Path() == pkg && (name == "" || n.Obj().Name() == name)
}

// namedOf returns the named type t is, or points to.
func namedOf(t types.Type) (*types.Named, bool) {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	n, ok := types.Unalias(t).(*types.Named)
	return n, ok && n.Obj().Pkg() != nil
}

// docHas returns whether a doc comment carries a line that starts with directive: a //-directive, such as
// //storelint:hydrator, as the comment itself.
func docHas(doc *ast.CommentGroup, directive string) bool {
	if doc == nil {
		return false
	}
	for _, c := range doc.List {
		text := c.Text
		if !strings.HasPrefix(directive, "//") {
			text = strings.TrimSpace(strings.TrimPrefix(text, "//"))
		}
		if text == directive || strings.HasPrefix(text, directive+" ") || strings.HasPrefix(text, directive+",") || strings.HasPrefix(text, directive+":") || strings.HasPrefix(text, directive+"=") {
			return true
		}
	}
	return false
}

// typeSpecs calls fn with each type declaration of the package's files and its doc comment.
func typeSpecs(pass *analysis.Pass, fn func(ts *ast.TypeSpec, doc *ast.CommentGroup)) {
	for _, f := range pass.Files {
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, spec := range gd.Specs {
				ts := spec.(*ast.TypeSpec)
				doc := ts.Doc
				if doc == nil && len(gd.Specs) == 1 {
					doc = gd.Doc
				}
				fn(ts, doc)
			}
		}
	}
}
