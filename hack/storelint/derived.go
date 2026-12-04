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
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/ast/inspector"
)

// checkDerivedWrites reports, outside pkg/state, tests included, an assignment to an entry's Derived or a part of it:
// e.Derived, e.Derived.X, through a pointer to the entry, or through a local defined as &e.Derived or &e.Derived.X. Only
// the Derives and Earmark pkg/state runs write Derived.
func checkDerivedWrites(pass *analysis.Pass, h *held, in *inspector.Inspector) {
	if pass.Pkg.Path() == statePkg || strings.HasPrefix(pass.Pkg.Path(), statePkg+"/") {
		return
	}
	in.Preorder([]ast.Node{(*ast.AssignStmt)(nil), (*ast.IncDecStmt)(nil)}, func(n ast.Node) {
		var lhs []ast.Expr
		switch n := n.(type) {
		case *ast.AssignStmt:
			if n.Tok != token.DEFINE {
				lhs = n.Lhs
			}
		case *ast.IncDecStmt:
			lhs = []ast.Expr{n.X}
		}
		for _, l := range lhs {
			if _, _, ok := h.entryPartWrite(l, "Derived", 0); ok {
				pass.Reportf(l.Pos(), "%s writes an entry's Derived: only Derives and Earmark write Derived", types.ExprString(l))
			}
		}
	})
}
