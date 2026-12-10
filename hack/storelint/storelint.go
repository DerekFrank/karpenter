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
//   - buildsite: a store, DerivedField or index descriptor is built in pkg/cluster, a subpackage of it, or a test.
//   - buildercall: outside pkg/cluster, a pkg/cluster builder, a function or method that builds one, itself or through
//     what it calls (cluster.New aside), is called only from a controller's Register(context.Context, manager.Manager)
//     error method, or a test.
//   - storeadd: a shared store is added to a manager only by cluster.State's RegisterHydrators.
//   - clusterwrite: an object a pkg/cluster value shares with a store, such as a NodeClaim entry's Derived.Linked.Node,
//     a NodeView's NodeClaim() or Node(), or an entry a pkg/cluster function returns, is neither passed to a client
//     write nor written through.
//   - nodefacts: outside pkg/cluster, a node fact NodeView owns is read through the NodeView, not from a node entry.
//   - register: no Operator's WithControllers is called: a controller is registered only through
//     cluster.State.RegisterControllers, the state's gate. statelint's gateregister reports a controller's Register
//     called outside a gate, and its gatedstore an object store built without WithGate.
//   - hydratorwrite: pkg/controllers never calls a hydrator's write API: a store's Feed, or a method of a pkg/cluster
//     type marked //storelint:hydrator.
//   - hydratornew: outside pkg/cluster, tests and pkg/test's helpers, nothing calls a hydrator's constructor, a
//     pkg/cluster function or method that returns a type marked //storelint:hydrator, such as prediction.NewWriter.
//   - clusterio: pkg/cluster makes no API writes, publishes no events, and takes no client or recorder that could.
//   - holdsclaim: each HoldableField's Holds is called from one package.
//   - spelledout: a state.Reader, state.Entry or state.Change is named by the kind's generated alias.
//   - subsetvalue: a SubsetOf's value is a comparable scalar or a +state:equal type, whose Equal is generated.
//   - readclient: outside pkg/cluster, pkg/operator, the wiring (pkg/controllers' controllers.go, kwok/), pkg/test,
//     test/ and hack/, no non-test declaration holds what reads the API server: a client.Client, a client.Reader, a
//     cache, anything with a client.Reader's List, or a field indexer. A Deprecated helper kept for the providers is
//     exempt.
//   - managerread: outside those places, no non-test code calls a manager's GetClient, GetAPIReader, GetCache or
//     GetFieldIndexer.
//   - informerwatch: no non-test controller in pkg/controllers watches through the manager's informers, with a
//     builder's For, Owns, Watches or WatchesMetadata, or a source.Kind: it wakes from a store's Source.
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
	managerPkg     = "sigs.k8s.io/controller-runtime/pkg/manager"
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

// rule is one of the package's rules: its analyzer's name, what it checks, the facts it exports, and the check.
type rule struct {
	name, doc string
	facts     []analysis.Fact
	check     func(*checker)
}

var rules = []rule{
	{name: "buildsite", doc: "reports a store, DerivedField or index built outside pkg/cluster and tests", check: checkBuildSites},
	{name: "buildercall", doc: "reports a pkg/cluster builder called outside a controller's Register and tests", facts: []analysis.Fact{new(builds)}, check: checkBuilderCalls},
	{name: "storeadd", doc: "reports a shared store added to a manager outside cluster.State's RegisterHydrators", check: checkStoreAdds},
	{name: "clusterwrite", doc: "reports a client write of, or a write through, an object a pkg/cluster value shares with a store", check: checkClusterWrites},
	{name: "nodefacts", doc: "reports a node fact NodeView owns read straight from a node entry outside pkg/cluster", check: checkNodeEntryFields},
	{name: "register", doc: "reports an Operator's WithControllers called outside pkg/cluster and tests", check: checkRegister},
	{name: "hydratorwrite", doc: "reports a hydrator's write API called from pkg/controllers", facts: []analysis.Fact{new(hydrator)}, check: checkHydratorWrites},
	{name: "hydratornew", doc: "reports a hydrator's constructor called outside pkg/cluster, pkg/test and tests", facts: []analysis.Fact{new(constructsHydrator)}, check: checkHydratorConstructors},
	{name: "clusterio", doc: "reports an API write, or a client that can write, in pkg/cluster", check: checkClusterIO},
	{name: "holdsclaim", doc: "reports a HoldableField whose Holds a second package calls", facts: []analysis.Fact{new(holdsClaims)}, check: checkHoldsClaims},
	{name: "spelledout", doc: "reports a spelled-out state.Reader, state.Entry or state.Change rather than the kind's generated alias", check: checkSpelledOut},
	{name: "readclient", doc: "reports a client.Reader, client.Client, cache or field indexer held outside pkg/cluster, pkg/operator and the wiring", check: checkReadClients},
	{name: "managerread", doc: "reports a manager's GetClient, GetAPIReader, GetCache or GetFieldIndexer called outside pkg/cluster, pkg/operator and the wiring", check: checkManagerReads},
	{name: "informerwatch", doc: "reports a controller in pkg/controllers that watches a kind through the manager's informers rather than a store's Source", check: checkInformerWatches},
	{name: "subsetvalue", doc: "reports a SubsetOf value that is neither a comparable scalar nor a +state:equal type, and a hand-written Equal of one", facts: []analysis.Fact{new(equalMarked)}, check: checkSubsetValues},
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
	Doc:      "checks Karpenter's layout of cluster state: where stores are built, registered and written, and how they're named",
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
		r.check(&checker{pass: pass, in: in, rule: r.name})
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

// enclosingFunc returns the function declaration the innermost node of stack is in, or nil at package level.
func enclosingFunc(stack []ast.Node) *ast.FuncDecl {
	for i := len(stack) - 1; i >= 0; i-- {
		if fn, ok := stack[i].(*ast.FuncDecl); ok {
			return fn
		}
	}
	return nil
}

// docHas returns whether a doc comment carries a line that starts with directive: a //-directive, such as
// //storelint:hydrator, as the comment itself, or a marker, such as +state:equal, as its text.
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
