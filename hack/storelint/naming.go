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

	"golang.org/x/tools/go/types/typeutil"
)

// aliased are the state types a kind's generated file aliases, which code names by the alias, such as
// nodeclaim.Reader or pod.Entry.
var aliased = map[string]bool{"Reader": true, "Entry": true, "Change": true}

// equalMarkers are the markers of a type the state generator writes the Equal of.
var equalMarkers = []string{"+state:equal", "+state:subset", "+state:contribution"}

// equalMarked is the fact of a type whose doc comment carries a marker the state generator writes the Equal of.
type equalMarked struct{}

func (*equalMarked) AFact()         {}
func (*equalMarked) String() string { return "equal" }

// checkSpelledOut reports a spelled-out state.Reader[...], state.Entry[...] or state.Change[...] outside the state
// package, the state generator's files, and a generic function or type that spells one out of its own type parameters:
// code names the kind's generated alias, such as nodeclaim.Reader. A *state.Store[...] is spelled out.
func checkSpelledOut(c *checker) {
	pass := c.pass
	if inState(pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.IndexExpr)(nil), (*ast.IndexListExpr)(nil)}, func(n ast.Node) {
		if isGenerated(pass.Fset, n.Pos()) {
			return
		}
		var x ast.Expr
		var indices []ast.Expr
		switch n := n.(type) {
		case *ast.IndexExpr:
			x, indices = n.X, []ast.Expr{n.Index}
		case *ast.IndexListExpr:
			x, indices = n.X, n.Indices
		}
		var id *ast.Ident
		switch x := ast.Unparen(x).(type) {
		case *ast.SelectorExpr:
			id = x.Sel
		case *ast.Ident:
			id = x
		default:
			return
		}
		tn, ok := pass.TypesInfo.Uses[id].(*types.TypeName)
		if !ok || tn.Pkg() == nil || tn.Pkg().Path() != statePkg || !aliased[tn.Name()] {
			return
		}
		for _, index := range indices {
			if t := pass.TypesInfo.TypeOf(index); t != nil && hasTypeParam(t) {
				return
			}
		}
		c.reportf(n.Pos(), "%s spells out state.%s: name the kind's generated alias, such as nodeclaim.%s", types.ExprString(n.(ast.Expr)), tn.Name(), tn.Name())
	})
}

// hasTypeParam returns whether t mentions a type parameter.
func hasTypeParam(t types.Type) bool {
	found := false
	var walk func(t types.Type, depth int)
	walk = func(t types.Type, depth int) {
		if found || depth > 8 {
			return
		}
		switch t := t.(type) {
		case *types.TypeParam:
			found = true
		case *types.Alias:
			if args := t.TypeArgs(); args != nil {
				for i := range args.Len() {
					walk(args.At(i), depth+1)
				}
			}
			walk(types.Unalias(t), depth+1)
		case *types.Named:
			if args := t.TypeArgs(); args != nil {
				for i := range args.Len() {
					walk(args.At(i), depth+1)
				}
			}
		case *types.Pointer:
			walk(t.Elem(), depth+1)
		case *types.Slice:
			walk(t.Elem(), depth+1)
		case *types.Array:
			walk(t.Elem(), depth+1)
		case *types.Map:
			walk(t.Key(), depth+1)
			walk(t.Elem(), depth+1)
		case *types.Chan:
			walk(t.Elem(), depth+1)
		case *types.Signature:
			for _, tuple := range []*types.Tuple{t.Params(), t.Results()} {
				for i := range tuple.Len() {
					walk(tuple.At(i).Type(), depth+1)
				}
			}
		}
	}
	walk(t, 0)
	return found
}

// checkSubsetValues exports the equalMarked fact of the package's types marked +state:equal, or another marker the
// state generator writes the Equal of, and reports a state.SubsetOf whose value is neither a comparable scalar, a basic
// type or a named one, nor such a type, and a hand-written Equal, one declared outside the state generator's file, of
// a type a SubsetOf's value is: at the Equal if the package declares it, else at the SubsetOf. ObjectSubset,
// EntrySubset, SemanticSubsetOf and a generated SubsetSpec's In are exempt, as is a value type of the state package.
func checkSubsetValues(c *checker) {
	pass := c.pass
	typeSpecs(pass, func(ts *ast.TypeSpec, doc *ast.CommentGroup) {
		tn, ok := pass.TypesInfo.Defs[ts.Name].(*types.TypeName)
		if !ok {
			return
		}
		for _, m := range equalMarkers {
			if docHas(doc, m) {
				pass.ExportObjectFact(tn, new(equalMarked))
				return
			}
		}
	})
	if inState(pass.Pkg.Path()) {
		return
	}
	reported := map[*types.Func]bool{}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Pkg().Path() != statePkg || fn.Name() != "SubsetOf" || fn.Type().(*types.Signature).Recv() != nil {
			return
		}
		sig := fn.Type().(*types.Signature)
		if inst, ok := pass.TypesInfo.Types[call.Fun]; ok {
			if s, ok := inst.Type.(*types.Signature); ok {
				sig = s
			}
		}
		if sig.Params().Len() < 2 {
			return
		}
		value, ok := types.Unalias(sig.Params().At(1).Type()).(*types.Signature)
		if !ok || value.Results().Len() != 1 {
			return
		}
		t := value.Results().At(0).Type()
		// A type parameter's value is the instantiation's, a SubsetOf in a generic function such as nodeclass.Source,
		// whose callers pick the value, which this rule doesn't follow.
		if _, param := types.Unalias(t).(*types.TypeParam); param {
			return
		}
		if _, basic := types.Unalias(t).Underlying().(*types.Basic); basic {
			return
		}
		nt, ok := types.Unalias(t).(*types.Named)
		if ok && nt.Obj().Pkg() != nil && nt.Obj().Pkg().Path() == statePkg {
			return
		}
		if !ok || !pass.ImportObjectFact(nt.Origin().Obj(), new(equalMarked)) {
			c.reportf(call.Pos(), "state.SubsetOf's value %s is neither a comparable scalar nor a +state:equal type: mark it +state:equal, whose Equal state-gen writes", types.TypeString(t, types.RelativeTo(pass.Pkg)))
			return
		}
		equal, _, _ := types.LookupFieldOrMethod(nt, true, nt.Obj().Pkg(), "Equal")
		m, ok := equal.(*types.Func)
		if !ok || isGenerated(pass.Fset, m.Pos()) || reported[m] {
			return
		}
		reported[m] = true
		at := call.Pos()
		if m.Pkg() == pass.Pkg {
			at = m.Pos()
		}
		c.reportf(at, "%s.Equal is hand-written, and %s is a SubsetOf's value: let state-gen write it from +state:equal", nt.Obj().Name(), nt.Obj().Name())
	})
}
