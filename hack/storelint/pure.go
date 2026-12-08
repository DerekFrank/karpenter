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

// pureArgs are the builders whose key and value funcs read only their source, and the indexes of those arguments.
var pureArgs = map[string][]int{"Derive": {2, 3}, "DeriveFrom": {2, 3}}

// storeReads are the methods of a pkg/state store, Reader or Index that read its entries.
var storeReads = map[string]bool{"Get": true, "List": true, "Keys": true}

// checkPureValues reports a Derive's or DeriveFrom's key or value func that reads a store's entries: a value reads
// only its source, and nothing recomputes it when another store changes, so what it needs of another store a Derive
// from that store carries onto the source's own entry. It skips tests, and a func it can't resolve to a func literal or
// a declared func, directly or through a variable defined as one.
func checkPureValues(pass *analysis.Pass, in *inspector.Inspector) {
	in.WithStack([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		if !push || isTest(pass, n.Pos()) {
			return true
		}
		call := n.(*ast.CallExpr)
		name, ok := builder(pass, call)
		if !ok {
			return true
		}
		for _, i := range pureArgs[name] {
			if len(call.Args) <= i {
				continue
			}
			_, body := fieldFunc(pass, call.Args[i], stack)
			if body == nil {
				continue
			}
			ast.Inspect(body, func(n ast.Node) bool {
				read, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := ast.Unparen(read.Fun).(*ast.SelectorExpr)
				if !ok || !storeReads[sel.Sel.Name] {
					return true
				}
				if fn, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == statePkg {
					pass.Reportf(read.Pos(), "a key or value of state.%s reads a store through %s: read only the source entry, and carry what it needs of another store onto it with a Derive from that store", name, types.ExprString(read.Fun))
				}
				return true
			})
		}
		return true
	})
}
