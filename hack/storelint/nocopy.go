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
	"golang.org/x/tools/go/types/typeutil"
)

const controllerutilPkg = "sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

// mutatingFuncs are the controllerutil functions that change the object they're passed first.
var mutatingFuncs = map[string]bool{"AddFinalizer": true, "RemoveFinalizer": true}

// clientWrites are the client methods that write the object they're passed with the server's response.
var clientWrites = map[string]bool{"Create": true, "Update": true, "Patch": true, "Delete": true}

// checkClusterWrites reports, outside tests, a client write of an object a pkg/cluster value shares with a store, and,
// outside the state package, tests included, a write through one: an assignment or ++/-- to a part of it, a map or
// slice element store, delete or clear of a map it holds, a pointer-receiver Set* method of it, such as SetConditions
// or SetLabels, a Set* on its StatusConditions(...), or controllerutil's AddFinalizer or RemoveFinalizer. The object is
// one held.object identifies; the write may be through a local or a pointer to a part of it; a local is what its last
// assignment before the write, by position, holds. In pkg/cluster, whose values they are, the fields of its own types
// aren't a store's objects. A write of an entry's Derived is statelint's derivedwrite, and isn't reported again.
func checkClusterWrites(c *checker) {
	pass := c.pass
	if inState(pass.Pkg.Path()) {
		return
	}
	defs := definitions(pass)
	writes := &held{pass: pass, defs: defs, ownFields: !inCluster(pass.Pkg.Path()), assigns: assignments(pass)}
	clientHeld := &held{pass: pass, defs: defs, ownFields: true}
	report := func(e ast.Expr) {
		c.reportf(e.Pos(), "%s writes through an object a pkg/cluster value shares with a store, which every reader shares: change a DeepCopy", types.ExprString(e))
	}
	c.in.Preorder([]ast.Node{(*ast.AssignStmt)(nil), (*ast.IncDecStmt)(nil), (*ast.CallExpr)(nil)}, func(n ast.Node) {
		var lhs []ast.Expr
		switch n := n.(type) {
		case *ast.AssignStmt:
			if n.Tok != token.DEFINE {
				lhs = n.Lhs
			}
		case *ast.IncDecStmt:
			lhs = []ast.Expr{n.X}
		case *ast.CallExpr:
			if obj, ok := writtenHeldObject(pass, clientHeld, n); ok && !isTest(pass, n.Pos()) {
				c.reportf(n.Pos(), "%s is an object a pkg/cluster value shares with the informer cache, which a client write overwrites: write a DeepCopy", types.ExprString(obj))
			} else if e, ok := writes.mutatedByCall(n); ok {
				report(e)
			}
		}
		for _, l := range lhs {
			if !writes.derivedPart(l, 0) && writes.memory(l, 0) {
				report(l)
			}
		}
	})
}

// writtenHeldObject returns the object a client write is passed, if it's one a pkg/cluster value shares with a store.
func writtenHeldObject(pass *analysis.Pass, h *held, call *ast.CallExpr) (ast.Expr, bool) {
	fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	if !ok || !clientWrites[fn.Name()] || fn.Pkg() == nil || fn.Pkg().Path() != clientPkg || len(call.Args) < 2 {
		return nil, false
	}
	return ast.Unparen(call.Args[1]), h.object(call.Args[1])
}

// derivedPart returns whether e is an entry's Derived or a part of it, which statelint's derivedwrite reports a write
// of.
func (h *held) derivedPart(e ast.Expr, depth int) bool {
	if depth > 8 {
		return false
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.SelectorExpr:
		s, ok := h.pass.TypesInfo.Selections[e]
		if !ok || s.Kind() != types.FieldVal {
			return false
		}
		if s.Obj().Name() == "Derived" && named(s.Recv(), statePkg, "Entry") {
			return true
		}
		return h.derivedPart(e.X, depth+1)
	case *ast.IndexExpr:
		return h.derivedPart(e.X, depth+1)
	case *ast.StarExpr:
		return h.derivedPart(e.X, depth+1)
	}
	return false
}

// mutatedByCall returns what call changes, if it changes an object a pkg/cluster value shares with a store: the map
// delete or clear is passed, the receiver of a pointer-receiver Set* method, the object whose StatusConditions() a
// Set* is called on, or the object controllerutil's AddFinalizer or RemoveFinalizer is passed.
func (h *held) mutatedByCall(call *ast.CallExpr) (ast.Expr, bool) {
	if id, ok := ast.Unparen(call.Fun).(*ast.Ident); ok {
		if b, ok := h.pass.TypesInfo.Uses[id].(*types.Builtin); ok && (b.Name() == "delete" || b.Name() == "clear") && len(call.Args) > 0 {
			return call.Args[0], h.value(call.Args[0], 0)
		}
		return nil, false
	}
	fn, ok := typeutil.Callee(h.pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Pkg() == nil {
		return nil, false
	}
	sig := fn.Type().(*types.Signature)
	if sig.Recv() == nil {
		if fn.Pkg().Path() == controllerutilPkg && mutatingFuncs[fn.Name()] && len(call.Args) > 0 {
			return call.Args[0], h.value(call.Args[0], 0)
		}
		return nil, false
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || !strings.HasPrefix(fn.Name(), "Set") || inCluster(fn.Pkg().Path()) || inState(fn.Pkg().Path()) {
		return nil, false
	}
	if conditions, ok := ast.Unparen(sel.X).(*ast.CallExpr); ok {
		inner, ok := ast.Unparen(conditions.Fun).(*ast.SelectorExpr)
		if !ok || inner.Sel.Name != "StatusConditions" {
			return nil, false
		}
		return inner.X, h.value(inner.X, 0)
	}
	switch types.Unalias(sig.Recv().Type()).Underlying().(type) {
	case *types.Pointer:
		if _, ptr := h.pass.TypesInfo.TypeOf(sel.X).Underlying().(*types.Pointer); ptr {
			return sel.X, h.value(sel.X, 0)
		}
		return sel.X, h.memory(sel.X, 0)
	case *types.Interface:
		return sel.X, h.value(sel.X, 0)
	}
	return nil, false
}

// value returns whether e's value reaches an object a pkg/cluster value shares with a store: it's one held.object
// identifies, or a part of, an element of, the address of a part of, or a local defined as, one. A DeepCopy, or any
// other call, is the caller's own.
func (h *held) value(e ast.Expr, depth int) bool {
	if depth > 16 {
		return false
	}
	e = ast.Unparen(e)
	// A local is what its last assignment before e holds, which held.object, reading its first, doesn't see.
	if _, local := e.(*ast.Ident); !local && h.objectDepth(e, 0) {
		return true
	}
	switch e := e.(type) {
	case *ast.SelectorExpr:
		s, ok := h.pass.TypesInfo.Selections[e]
		if !ok || s.Kind() != types.FieldVal {
			return false
		}
		return h.value(e.X, depth+1)
	case *ast.IndexExpr:
		switch h.pass.TypesInfo.TypeOf(e.X).Underlying().(type) {
		case *types.Slice, *types.Map, *types.Array, *types.Pointer:
			return h.value(e.X, depth+1)
		}
	case *ast.SliceExpr:
		return h.value(e.X, depth+1)
	case *ast.StarExpr:
		return h.value(e.X, depth+1)
	case *ast.TypeAssertExpr:
		return h.value(e.X, depth+1)
	case *ast.UnaryExpr:
		return e.Op == token.AND && h.memory(e.X, depth+1)
	case *ast.CallExpr:
		// A conversion, T(x), is x.
		if tv, ok := h.pass.TypesInfo.Types[e.Fun]; ok && tv.IsType() && len(e.Args) == 1 {
			return h.value(e.Args[0], depth+1)
		}
	case *ast.Ident:
		v, ok := h.pass.TypesInfo.ObjectOf(e).(*types.Var)
		if !ok {
			return false
		}
		d, ok := h.defs[v]
		if a, found := h.lastAssign(v, e.Pos()); found {
			d, ok = a, true
		}
		if !ok || d.param || d.rhs == nil || (!d.ranged && d.index != 0) {
			return false
		}
		if _, object := v.Type().(*types.Pointer); d.ranged && object && h.sharedEntry(d.rhs, 0) {
			// An element of what a pkg/cluster function returns, such as NodePools.UnlaunchedNodeClaims.
			return true
		}
		return h.value(d.rhs, depth+1)
	}
	return false
}

// memory returns whether e, an assignment's target, is a location in an object a pkg/cluster value shares with a
// store: a field reached through a pointer whose value reaches one, an element of a map or slice that does, or a part
// of such a location. A local variable is never one: assigning it changes only the local.
func (h *held) memory(e ast.Expr, depth int) bool {
	if depth > 16 {
		return false
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.SelectorExpr:
		s, ok := h.pass.TypesInfo.Selections[e]
		if !ok || s.Kind() != types.FieldVal {
			return false
		}
		if s.Indirect() {
			// An embedded pointer on the way to the field holds the store's memory if what it's embedded in does.
			if _, ptr := h.pass.TypesInfo.TypeOf(e.X).Underlying().(*types.Pointer); ptr {
				return h.value(e.X, depth+1)
			}
			return h.memory(e.X, depth+1) || h.value(e.X, depth+1)
		}
		return h.memory(e.X, depth+1)
	case *ast.IndexExpr:
		switch h.pass.TypesInfo.TypeOf(e.X).Underlying().(type) {
		case *types.Slice, *types.Map, *types.Pointer:
			return h.value(e.X, depth+1)
		case *types.Array:
			return h.memory(e.X, depth+1)
		}
	case *ast.StarExpr:
		return h.value(e.X, depth+1)
	}
	return false
}

// assignment is a definition of a local variable, and where it takes effect: the end of its statement, or of a range
// statement's range expression.
type assignment struct {
	definition
	at token.Pos
}

// assignments maps each local variable of the package's files to every assignment of it, in order.
func assignments(pass *analysis.Pass) map[*types.Var][]assignment {
	out := map[*types.Var][]assignment{}
	add := func(ident ast.Expr, d definition, at token.Pos) {
		id, ok := ident.(*ast.Ident)
		if !ok {
			return
		}
		if v, ok := pass.TypesInfo.ObjectOf(id).(*types.Var); ok {
			out[v] = append(out[v], assignment{definition: d, at: at})
		}
	}
	for _, f := range pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.AssignStmt:
				for i, lhs := range n.Lhs {
					if len(n.Rhs) == len(n.Lhs) {
						add(lhs, definition{rhs: n.Rhs[i]}, n.End())
					} else if len(n.Rhs) == 1 {
						add(lhs, definition{rhs: n.Rhs[0], index: i}, n.End())
					}
				}
			case *ast.ValueSpec:
				for i, name := range n.Names {
					if len(n.Values) == len(n.Names) {
						add(name, definition{rhs: n.Values[i]}, n.End())
					} else if len(n.Values) == 1 {
						add(name, definition{rhs: n.Values[0], index: i}, n.End())
					}
				}
			case *ast.RangeStmt:
				if n.Value != nil {
					add(n.Value, definition{rhs: n.X, ranged: true}, n.X.End())
				}
			}
			return true
		})
	}
	return out
}

// lastAssign returns the last assignment of v that takes effect before pos, if assignments are tracked.
func (h *held) lastAssign(v *types.Var, pos token.Pos) (definition, bool) {
	var last *assignment
	for i, a := range h.assigns[v] {
		if a.at <= pos && (last == nil || a.at > last.at) {
			last = &h.assigns[v][i]
		}
	}
	if last == nil {
		return definition{}, false
	}
	return last.definition, true
}
