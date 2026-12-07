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
	"golang.org/x/tools/go/ast/inspector"
)

// fieldArgs are the builders that take a field func, and the index of the argument it is.
var fieldArgs = map[string]int{"Derive": 4, "DeriveFrom": 5, "NewEarmark": 1}

// checkFieldFuncs reports a Derive's or NewEarmark' field func that returns its parameter, the whole Derived, rather
// than the address of one of its fields: one Derive writes one field. It checks tests too. A field func it can't
// resolve to a func literal or a declared func, directly or through a variable defined as one, isn't reported.
func checkFieldFuncs(pass *analysis.Pass, in *inspector.Inspector) {
	in.WithStack([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		if !push {
			return true
		}
		call := n.(*ast.CallExpr)
		name, ok := builder(pass, call)
		if !ok {
			return true
		}
		i, ok := fieldArgs[name]
		if !ok || len(call.Args) <= i {
			return true
		}
		t, body := fieldFunc(pass, call.Args[i], stack)
		if t == nil || !returnsParam(pass, t, body) {
			return true
		}
		pass.Reportf(call.Args[i].Pos(), "the field func of state.%s returns its parameter, the whole Derived: return the address of one field (&d.X), wrapping a Derived that is the field itself in a one-field struct", name)
		return true
	})
}

// fieldFunc resolves a field func argument to its literal's or declaration's type and body, or nil.
func fieldFunc(pass *analysis.Pass, arg ast.Expr, stack []ast.Node) (*ast.FuncType, *ast.BlockStmt) {
	switch arg := ast.Unparen(arg).(type) {
	case *ast.FuncLit:
		return arg.Type, arg.Body
	case *ast.Ident:
		switch obj := pass.TypesInfo.Uses[arg].(type) {
		case *types.Func:
			if decl := funcDecl(pass, obj); decl != nil && decl.Body != nil {
				return decl.Type, decl.Body
			}
		case *types.Var:
			if lit := assignedFuncLit(pass, obj, stack); lit != nil {
				return lit.Type, lit.Body
			}
		}
	}
	return nil, nil
}

// funcDecl returns the declaration of fn among the package's files.
func funcDecl(pass *analysis.Pass, fn *types.Func) *ast.FuncDecl {
	for _, f := range pass.Files {
		for _, d := range f.Decls {
			if decl, ok := d.(*ast.FuncDecl); ok && pass.TypesInfo.Defs[decl.Name] == fn {
				return decl
			}
		}
	}
	return nil
}

// assignedFuncLit returns the func literal a local variable is assigned in the function enclosing the call, or nil if
// it's assigned anything else, or more than once.
func assignedFuncLit(pass *analysis.Pass, v *types.Var, stack []ast.Node) *ast.FuncLit {
	scope := enclosingFunc(stack)
	if scope == nil {
		return nil
	}
	var lit *ast.FuncLit
	assigned := 0
	assign := func(id *ast.Ident, rhs ast.Expr) {
		if pass.TypesInfo.Defs[id] != v && pass.TypesInfo.Uses[id] != v {
			return
		}
		assigned++
		lit, _ = ast.Unparen(rhs).(*ast.FuncLit)
	}
	ast.Inspect(scope, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			if len(n.Rhs) != len(n.Lhs) {
				return true
			}
			for i, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok {
					assign(id, n.Rhs[i])
				}
			}
		case *ast.ValueSpec:
			if len(n.Values) != len(n.Names) {
				return true
			}
			for i, id := range n.Names {
				assign(id, n.Values[i])
			}
		}
		return true
	})
	if assigned != 1 {
		return nil
	}
	return lit
}

// returnsParam returns whether a func of one parameter returns that parameter itself.
func returnsParam(pass *analysis.Pass, t *ast.FuncType, body *ast.BlockStmt) bool {
	if t.Params == nil || len(t.Params.List) != 1 || len(t.Params.List[0].Names) != 1 {
		return false
	}
	param := pass.TypesInfo.Defs[t.Params.List[0].Names[0]]
	if param == nil {
		return false
	}
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if ret, ok := n.(*ast.ReturnStmt); ok && len(ret.Results) == 1 {
			if id, ok := ast.Unparen(ret.Results[0]).(*ast.Ident); ok && pass.TypesInfo.Uses[id] == param {
				found = true
			}
		}
		return true
	})
	return found
}
