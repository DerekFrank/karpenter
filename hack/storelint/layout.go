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

// builders are the state package's functions that build a store, a DerivedField or an index descriptor.
var builders = map[string]bool{
	"NewObjectStore": true, "NewStore": true, "DerivedFieldOf": true, "DeriveFromSelf": true,
	"IndexOn": true, "IndexOnSubset": true, "OrderedIndexOn": true, "LabelIndexOn": true,
}

// stateRegisters are the methods of cluster.State that start the shared state: they alone add a store to a manager.
var stateRegisters = map[string]bool{"RegisterHydrators": true}

// builds is the fact of a pkg/cluster function or method that builds a store, a DerivedField or an index, itself or
// through a function of its package, or of another pkg/cluster package, that does, such as nodepool.NodeIndexes: a
// builder, which a controller calls from its Register with its policy. cluster.New, which builds the state every
// controller is given, carries none.
type builds struct{ Builder bool }

func (*builds) AFact()         {}
func (*builds) String() string { return "builds" }

// checkBuildSites reports a state builder called outside pkg/cluster and tests.
func checkBuildSites(c *checker) {
	if inCluster(c.pass.Pkg.Path()) || inState(c.pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if name, ok := builder(c.pass, call); ok && !isTest(c.pass, call.Pos()) {
			c.reportf(call.Pos(), "state.%s builds a store: build it in pkg/cluster, behind a builder a controller's Register(context.Context, manager.Manager) error calls with its policy", name)
		}
	})
}

// checkBuilderCalls exports the builds fact of pkg/cluster's builders, and reports, outside pkg/cluster, a call of one
// anywhere but a controller's Register or a test.
func checkBuilderCalls(c *checker) {
	if inCluster(c.pass.Pkg.Path()) {
		exportBuilders(c.pass)
		return
	}
	c.in.WithStack([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		call := n.(*ast.CallExpr)
		if !push || isTest(c.pass, call.Pos()) {
			return true
		}
		if name, ok := clusterBuilder(c.pass, call); ok && !registerMethod(c.pass, enclosingFunc(stack)) {
			c.reportf(call.Pos(), "%s is a pkg/cluster builder of a store, a DerivedField or an index: call it from a controller's Register(context.Context, manager.Manager) error", name)
		}
		return true
	})
}

// checkStoreAdds reports a manager's Add of a shared store anywhere but cluster.State's RegisterHydrators.
func checkStoreAdds(c *checker) {
	c.in.WithStack([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		call := n.(*ast.CallExpr)
		if !push {
			return true
		}
		if store, ok := addedSharedStore(c.pass, call); ok && !stateRegister(c.pass, enclosingFunc(stack)) {
			c.reportf(call.Pos(), "%s is a shared store: only cluster.State.RegisterHydrators adds it to the manager", types.ExprString(store))
		}
		return true
	})
}

// builder returns the name of the state builder call calls, if it calls one.
func builder(pass *analysis.Pass, call *ast.CallExpr) (string, bool) {
	fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != statePkg || !builders[fn.Name()] {
		return "", false
	}
	if sig, ok := fn.Type().(*types.Signature); !ok || sig.Recv() != nil {
		return "", false
	}
	return fn.Name(), true
}

// clusterBuilder returns the name of the pkg/cluster function or method call calls, if it carries the builds fact.
func clusterBuilder(pass *analysis.Pass, call *ast.CallExpr) (string, bool) {
	fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Pkg() == nil || !inCluster(fn.Pkg().Path()) {
		return "", false
	}
	if !pass.ImportObjectFact(fn.Origin(), new(builds)) {
		return "", false
	}
	return types.ExprString(call.Fun), true
}

// exportBuilders exports the builds fact of each function and method of the package that builds a store, a
// DerivedField or an index, itself or through a function or method of the package, or of another pkg/cluster package,
// that does. cluster.New builds the state a controller is given, once, where the operator is wired, and carries no
// fact.
func exportBuilders(pass *analysis.Pass) {
	direct := map[*types.Func]bool{}
	calls := map[*types.Func][]*types.Func{}
	for _, file := range pass.Files {
		if isTest(pass, file.Pos()) {
			continue
		}
		for _, decl := range file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			obj, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func)
			if !ok {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if _, ok := builder(pass, call); ok {
					direct[obj] = true
				} else if _, ok := clusterBuilder(pass, call); ok {
					direct[obj] = true
				} else if callee, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func); ok && callee.Pkg() == pass.Pkg {
					calls[obj] = append(calls[obj], callee.Origin())
				}
				return true
			})
		}
	}
	for changed := true; changed; {
		changed = false
		for caller, callees := range calls {
			if direct[caller] {
				continue
			}
			for _, callee := range callees {
				if direct[callee] {
					direct[caller], changed = true, true
					break
				}
			}
		}
	}
	for fn := range direct {
		if !stateConstructor(fn) {
			pass.ExportObjectFact(fn, &builds{Builder: true})
		}
	}
}

// stateConstructor returns whether fn is cluster.New, which builds the State every controller is given.
func stateConstructor(fn *types.Func) bool {
	return fn.Name() == "New" && fn.Pkg().Path() == clusterPkg && fn.Type().(*types.Signature).Recv() == nil
}

// registerMethod returns whether fn is a method Register(context.Context, manager.Manager) error.
func registerMethod(pass *analysis.Pass, fn *ast.FuncDecl) bool {
	if fn == nil || fn.Recv == nil || fn.Name.Name != "Register" {
		return false
	}
	obj, ok := pass.TypesInfo.Defs[fn.Name].(*types.Func)
	return ok && registerSignature(obj.Type().(*types.Signature))
}

// registerSignature returns whether sig is (context.Context, manager.Manager) error.
func registerSignature(sig *types.Signature) bool {
	if sig.Params().Len() != 2 || sig.Results().Len() != 1 {
		return false
	}
	return named(sig.Params().At(0).Type(), "context", "Context") &&
		named(sig.Params().At(1).Type(), managerPkg, "Manager") &&
		types.Identical(sig.Results().At(0).Type(), types.Universe.Lookup("error").Type())
}

// stateRegister returns whether fn is cluster.State's RegisterHydrators.
func stateRegister(pass *analysis.Pass, fn *ast.FuncDecl) bool {
	if pass.Pkg.Path() != clusterPkg || fn == nil || fn.Recv == nil || !stateRegisters[fn.Name.Name] || len(fn.Recv.List) != 1 {
		return false
	}
	return named(pass.TypesInfo.TypeOf(fn.Recv.List[0].Type), clusterPkg, "State")
}

// addedSharedStore returns the shared store a manager.Manager's Add call adds: a *state.Store, which pkg/cluster
// builds, or a kind's Store a pkg/cluster subpackage declares, such as *node.Store, which runs as a manager runnable.
func addedSharedStore(pass *analysis.Pass, call *ast.CallExpr) (ast.Expr, bool) {
	fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Name() != "Add" || fn.Pkg() == nil || fn.Pkg().Path() != managerPkg || len(call.Args) != 1 {
		return nil, false
	}
	arg := ast.Unparen(call.Args[0])
	t := pass.TypesInfo.TypeOf(arg)
	return arg, named(t, statePkg, "Store") || kindStore(t)
}

// kindStore returns whether t is a kind's Store, which a pkg/cluster subpackage declares, such as *node.Store.
func kindStore(t types.Type) bool {
	n, ok := namedOf(t)
	return ok && inCluster(n.Obj().Pkg().Path()) && n.Obj().Pkg().Path() != clusterPkg && n.Obj().Name() == "Store"
}
