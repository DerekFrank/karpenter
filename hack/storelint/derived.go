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
// the Derivations pkg/state runs write Derived.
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
				pass.Reportf(l.Pos(), "%s writes an entry's Derived: only Derives write Derived", types.ExprString(l))
			}
		}
	})
}

// entryPartWrite returns the field of an entry's part named part, such as its Derived, an assignment to e writes, as
// D.X, and the entry, or the pointer to it, it writes through, if e is that part or a part of it: e.Derived.X, a local
// defined as &e.Derived or &e.Derived.X, or a part of one. The field is "" for e.Derived itself.
func (h *held) entryPartWrite(e ast.Expr, part string, depth int) (field string, base ast.Expr, ok bool) {
	if depth > 8 {
		return "", nil, false
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.SelectorExpr:
		s, isSel := h.pass.TypesInfo.Selections[e]
		if !isSel || s.Kind() != types.FieldVal {
			return "", nil, false
		}
		if s.Obj().Name() == part && named(s.Recv(), statePkg, "Entry") {
			return "", e.X, true
		}
		field, base, ok := h.entryPartWrite(e.X, part, depth+1)
		if ok && field == "" {
			field = typeKey(s.Recv()) + "." + e.Sel.Name
		}
		return field, base, ok
	case *ast.IndexExpr:
		return h.entryPartWrite(e.X, part, depth+1)
	case *ast.StarExpr:
		return h.entryPartWrite(e.X, part, depth+1)
	case *ast.Ident:
		v, isVar := h.pass.TypesInfo.ObjectOf(e).(*types.Var)
		if !isVar {
			return "", nil, false
		}
		d, has := h.defs[v]
		if !has || d.param || d.ranged || d.rhs == nil || d.index != 0 {
			return "", nil, false
		}
		if u, isAddr := ast.Unparen(d.rhs).(*ast.UnaryExpr); isAddr && u.Op == token.AND {
			return h.entryPartWrite(u.X, part, depth+1)
		}
	}
	return "", nil, false
}

// typeKey names t, or what it points to, by its package path.
func typeKey(t types.Type) string {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	return types.TypeString(types.Unalias(t), func(p *types.Package) string { return p.Path() })
}
