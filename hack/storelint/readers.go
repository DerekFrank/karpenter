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
	"go/token"
	"go/types"
	"path/filepath"
	"strings"

	"golang.org/x/tools/go/types/typeutil"
)

const (
	operatorPkg  = karpenterPkg + "/pkg/operator"
	kwokPkg      = karpenterPkg + "/kwok"
	e2ePkg       = karpenterPkg + "/test"
	draKwokPkg   = karpenterPkg + "/dra-kwok-driver"
	hackPkg      = karpenterPkg + "/hack"
	crClusterPkg = "sigs.k8s.io/controller-runtime/pkg/cluster"
	crBuilderPkg = "sigs.k8s.io/controller-runtime/pkg/builder"
	crSourcePkg  = "sigs.k8s.io/controller-runtime/pkg/source"
	// crCacheAPIPkg is where client.FieldIndexer, an alias, and the Object its IndexField takes are declared.
	crCacheAPIPkg = "sigs.k8s.io/controller-runtime/pkg/cache/cacheapi"
	deprecatedDoc = "Deprecated:"
)

// under returns whether path is pkg or one of its subpackages.
func under(path, pkg string) bool { return path == pkg || strings.HasPrefix(path, pkg+"/") }

// wiring returns whether pos, in the package at path, is where the operator is wired, which may hold a client that
// reads, a cache and a field indexer, and hand out the writer: pkg/cluster, pkg/operator, pkg/controllers'
// controllers.go, the KWOK provider and its DRA driver, pkg/test's helpers, the e2e suites under test/, and hack/.
func wiring(c *checker, path string, pos token.Pos) bool {
	if inCluster(path) || under(path, operatorPkg) || under(path, kwokPkg) || under(path, draKwokPkg) || inTestHelpers(path) || under(path, e2ePkg) || under(path, hackPkg) {
		return true
	}
	f := c.pass.Fset.File(pos)
	return path == controllersPkg && f != nil && filepath.Base(f.Name()) == "controllers.go"
}

// deprecated returns whether the innermost declaration of stack, a function or a type, is documented Deprecated: a
// client helper kept for the providers that still call it, which goes when they stop.
func deprecated(stack []ast.Node) bool {
	for i := len(stack) - 1; i >= 0; i-- {
		switch n := stack[i].(type) {
		case *ast.FuncDecl:
			return docContains(n.Doc, deprecatedDoc)
		case *ast.GenDecl:
			if docContains(n.Doc, deprecatedDoc) {
				return true
			}
		case *ast.TypeSpec:
			if docContains(n.Doc, deprecatedDoc) {
				return true
			}
		}
	}
	return false
}

func docContains(doc *ast.CommentGroup, s string) bool {
	return doc != nil && strings.Contains(doc.Text(), s)
}

// readsAPI returns whether t reads the API server or a cache of it: whether it's a client.Client, a client.Reader, a
// cache, or anything else with a client.Reader's List(context.Context, client.ObjectList, ...client.ListOption), or
// is a client.FieldIndexer.
func readsAPI(t types.Type) bool {
	if named(t, clientPkg, "FieldIndexer") || named(t, crCacheAPIPkg, "FieldIndexer") {
		return true
	}
	sets := []*types.MethodSet{types.NewMethodSet(t)}
	if _, ptr := types.Unalias(t).(*types.Pointer); !ptr && !types.IsInterface(t) {
		sets = append(sets, types.NewMethodSet(types.NewPointer(t)))
	}
	for _, ms := range sets {
		for i := range ms.Len() {
			fn, ok := ms.At(i).Obj().(*types.Func)
			if !ok {
				continue
			}
			sig := fn.Type().(*types.Signature)
			switch fn.Name() {
			case "List":
				if sig.Params().Len() == 3 && sig.Variadic() && named(sig.Params().At(1).Type(), clientPkg, "ObjectList") {
					return true
				}
			case "IndexField":
				if sig.Params().Len() == 4 && (named(sig.Params().At(1).Type(), clientPkg, "Object") || named(sig.Params().At(1).Type(), crCacheAPIPkg, "Object")) {
					return true
				}
			}
		}
	}
	return false
}

// checkReadClients reports, in a non-test file outside the wiring, a struct field, parameter, result, variable or
// conversion of a type that reads the API server or a cache of it (readsAPI), unless it's a Deprecated declaration's: a
// controller reads cluster state through pkg/cluster's Readers, and writes through the writer.Client the wiring hands
// it.
func checkReadClients(c *checker) {
	pass := c.pass
	path := pkgPath(pass.Pkg)
	c.in.WithStack([]ast.Node{(*ast.Field)(nil), (*ast.ValueSpec)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		if !push || isTest(pass, n.Pos()) || wiring(c, path, n.Pos()) || isGenerated(pass.Fset, n.Pos()) {
			return true
		}
		var typ ast.Expr
		switch n := n.(type) {
		case *ast.Field:
			typ = n.Type
		case *ast.ValueSpec:
			typ = n.Type
		}
		if typ == nil {
			return true
		}
		if t := pass.TypesInfo.TypeOf(typ); t != nil && readsAPI(t) && !deprecated(stack) {
			c.reportf(n.Pos(), "%s reads the API server: only pkg/cluster, pkg/operator and the wiring hold a client.Reader, a cache or a field indexer; read cluster state's Readers and write through writer.Client", types.ExprString(typ))
		}
		return true
	})
}

// managerReads are the methods of a manager, or a controller-runtime cluster.Cluster, that hand out what reads the API
// server or its cache.
var managerReads = map[string]bool{"GetClient": true, "GetAPIReader": true, "GetCache": true, "GetFieldIndexer": true}

// checkManagerReads reports, in a non-test file outside the wiring, a call of a manager's GetClient, GetAPIReader,
// GetCache or GetFieldIndexer: those hand out what reads the API server, which only pkg/cluster, pkg/operator and the
// wiring may hold.
func checkManagerReads(c *checker) {
	pass := c.pass
	path := pkgPath(pass.Pkg)
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(pass, call.Pos()) || wiring(c, path, call.Pos()) {
			return
		}
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil || !managerReads[fn.Name()] || fn.Type().(*types.Signature).Recv() == nil {
			return
		}
		if p := fn.Pkg().Path(); p == crClusterPkg || p == managerPkg {
			c.reportf(call.Pos(), "%s hands out what reads the API server: only pkg/cluster, pkg/operator and the wiring call it", types.ExprString(call.Fun))
		}
	})
}

// informerWatches are the builder's methods that watch a kind through the manager's informers.
var informerWatches = map[string]bool{"For": true, "Owns": true, "Watches": true, "WatchesMetadata": true}

// checkInformerWatches reports, in a non-test file of pkg/controllers, a controller builder's For, Owns, Watches or
// WatchesMetadata, and a source.Kind: they watch a kind through the manager's informers, and a controller wakes from a
// store's Source, through WatchesRawSource, instead.
func checkInformerWatches(c *checker) {
	pass := c.pass
	if !inControllers(pkgPath(pass.Pkg)) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(pass, call.Pos()) {
			return
		}
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil {
			return
		}
		switch sig := fn.Type().(*types.Signature); {
		case fn.Pkg().Path() == crBuilderPkg && sig.Recv() != nil && informerWatches[fn.Name()]:
			// A builder's calls chain, so the report is at the method's name, not the chain's start.
			pos := call.Pos()
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				pos = sel.Sel.Pos()
			}
			c.reportf(pos, "%s watches a kind through the manager's informers: wake the controller from a store's Source with WatchesRawSource", fn.Name())
		case fn.Pkg().Path() == crSourcePkg && sig.Recv() == nil && (fn.Name() == "Kind" || fn.Name() == "TypedKind"):
			c.reportf(call.Pos(), "%s watches a kind through the manager's informers: wake the controller from a store's Source with WatchesRawSource", types.ExprString(call.Fun))
		}
	})
}
