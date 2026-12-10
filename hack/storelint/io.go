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

package storelint

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

// hydratorDirective marks, in a pkg/cluster type's doc comment, a hydrator: a type whose methods write cluster state
// from outside the informers, such as the instance type Publisher, the overlay Adjustments or the NodeClass feed.
const hydratorDirective = "//storelint:hydrator"

// hydrator is the fact of a pkg/cluster type marked //storelint:hydrator.
type hydrator struct{}

func (*hydrator) AFact()         {}
func (*hydrator) String() string { return "hydrator" }

// constructsHydrator is the fact hydratornew exports of a pkg/cluster type marked //storelint:hydrator, as hydratorwrite
// exports hydrator: an analyzer's fact types are its own.
type constructsHydrator struct{}

func (*constructsHydrator) AFact()         {}
func (*constructsHydrator) String() string { return "hydrator" }

// apiWrites are the methods of a client, or of its Status() or SubResource() writer, that write the API server.
var apiWrites = map[string]bool{"Create": true, "Update": true, "Patch": true, "Delete": true, "DeleteAllOf": true}

// evictions are the methods of client-go's eviction clients, which evict a pod.
var evictions = map[string]bool{"Evict": true, "EvictV1": true, "EvictV1beta1": true}

// checkHydratorWrites exports the hydrator fact of pkg/cluster's types marked //storelint:hydrator, and reports, in
// pkg/controllers, tests included, a call of a store's Feed or of a hydrator's method: controllers write cluster state
// only through the holds they claim.
func checkHydratorWrites(c *checker) {
	pass := c.pass
	exportHydrators(pass, func() analysis.Fact { return new(hydrator) })
	if !inControllers(pkgPath(pass.Pkg)) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil {
			return
		}
		recv := fn.Type().(*types.Signature).Recv()
		if recv == nil {
			return
		}
		rn, ok := namedOf(recv.Type())
		if !ok {
			return
		}
		switch path := rn.Obj().Pkg().Path(); {
		case path == statePkg && rn.Obj().Name() == "Store" && fn.Name() == "Feed":
			c.reportf(call.Pos(), "%s feeds a store, which is a hydrator's write: a controller writes cluster state only through the holds it claims", types.ExprString(call.Fun))
		case inCluster(path) && pass.ImportObjectFact(rn.Origin().Obj(), new(hydrator)):
			c.reportf(call.Pos(), "%s is a hydrator's write: a controller writes cluster state only through the holds it claims", types.ExprString(call.Fun))
		}
	})
}

// exportHydrators exports fact, a new hydrator fact, of the package's types marked //storelint:hydrator, if it's
// pkg/cluster or a subpackage of it.
func exportHydrators(pass *analysis.Pass, fact func() analysis.Fact) {
	if !inCluster(pass.Pkg.Path()) {
		return
	}
	typeSpecs(pass, func(ts *ast.TypeSpec, doc *ast.CommentGroup) {
		if tn, ok := pass.TypesInfo.Defs[ts.Name].(*types.TypeName); ok && docHas(doc, hydratorDirective) {
			pass.ExportObjectFact(tn, fact())
		}
	})
}

// checkHydratorConstructors reports, outside pkg/cluster, tests and pkg/test, a call of a hydrator's constructor: a
// pkg/cluster function or method that returns a type marked //storelint:hydrator, such as prediction.NewWriter. A
// hydrator's constructor is exported for cluster.State.RegisterHydrators, which builds the operator's hydrators, and for
// pkg/test's helpers, which build those a spec drives; a controller never holds one.
func checkHydratorConstructors(c *checker) {
	pass := c.pass
	exportHydrators(pass, func() analysis.Fact { return new(constructsHydrator) })
	if path := pkgPath(pass.Pkg); inCluster(path) || inTestHelpers(path) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(pass, call.Pos()) {
			return
		}
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil || !inCluster(fn.Pkg().Path()) {
			return
		}
		results := fn.Type().(*types.Signature).Results()
		for i := range results.Len() {
			if rn, ok := namedOf(results.At(i).Type()); ok && inCluster(rn.Obj().Pkg().Path()) &&
				pass.ImportObjectFact(rn.Origin().Obj(), new(constructsHydrator)) {
				c.reportf(call.Pos(), "%s builds %s, a hydrator: only cluster.State.RegisterHydrators builds one, and pkg/test's helpers for a spec", types.ExprString(call.Fun), rn.Obj().Name())
				return
			}
		}
	})
}

// checkClusterIO reports, in pkg/cluster outside tests, an API write: a call of a client's, or its Status() or
// SubResource() writer's, Create, Update, Patch, Delete or DeleteAllOf, of overlay.Client's, an eviction, or an events
// recorder's Publish; and a struct field, parameter or result of a client.Client, client.Writer, *overlay.Client or
// events.Recorder, which can write. pkg/cluster reads through *overlay.Source, client.Reader and the cloud provider, and
// records the events it decides on for a gated controller to publish.
func checkClusterIO(c *checker) {
	pass := c.pass
	if !inCluster(pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil), (*ast.Field)(nil)}, func(n ast.Node) {
		if isTest(pass, n.Pos()) {
			return
		}
		switch n := n.(type) {
		case *ast.CallExpr:
			fn, ok := typeutil.Callee(pass.TypesInfo, n).(*types.Func)
			if !ok || fn.Pkg() == nil || fn.Type().(*types.Signature).Recv() == nil {
				return
			}
			path := fn.Pkg().Path()
			if (apiWrites[fn.Name()] && (path == clientPkg || path == overlayPkg)) || evictions[fn.Name()] ||
				(fn.Name() == "Publish" && path == eventsPkg) {
				c.reportf(n.Pos(), "%s writes the API server: pkg/cluster only reads, through *overlay.Source, client.Reader and the cloud provider", types.ExprString(n.Fun))
			}
		case *ast.Field:
			if t := pass.TypesInfo.TypeOf(n.Type); t != nil && writer(t) {
				c.reportf(n.Pos(), "%s can write the API server: pkg/cluster takes *overlay.Source, client.Reader or the cloud provider, and records events for a controller to publish", types.ExprString(n.Type))
			}
		}
	})
}

// writer returns whether t is a client.Client, a client.Writer, an *overlay.Client or an events.Recorder.
func writer(t types.Type) bool {
	if _, ok := types.Unalias(t).(*types.Pointer); ok {
		return named(t, overlayPkg, "Client")
	}
	return named(t, clientPkg, "Client") || named(t, clientPkg, "Writer") || named(t, eventsPkg, "Recorder")
}
