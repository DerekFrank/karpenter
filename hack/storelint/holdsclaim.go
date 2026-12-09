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
	"maps"
	"slices"
	"sort"
	"strings"

	"golang.org/x/tools/go/types/typeutil"
)

// holdsClaims is the package fact of the HoldableFields whose Holds the package and the packages it imports, directly
// or not, call, outside tests: each field, named by the package path of the variable its selector chain starts from
// and the chain, such as sigs.k8s.io/karpenter/pkg/cluster/nodeclaim.Fields.Nominations, to the packages that call
// it, each with the position of its first call, sorted, as a fact's encoding must be deterministic.
type holdsClaims struct {
	Claims []claim
}

// claim is a package's call of a field's Holds, at Pos.
type claim struct{ Field, Pkg, Pos string }

func (*holdsClaims) AFact() {}
func (f *holdsClaims) String() string {
	var out []string
	for _, c := range f.Claims {
		out = append(out, c.Field+"="+c.Pkg)
	}
	return "holds " + strings.Join(out, " ")
}

// fields returns the claims by field, and by package.
func (f *holdsClaims) fields() map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, c := range f.Claims {
		if out[c.Field] == nil {
			out[c.Field] = map[string]string{}
		}
		out[c.Field][c.Pkg] = c.Pos
	}
	return out
}

// claimsOf returns the claims of fields, sorted.
func claimsOf(fields map[string]map[string]string) *holdsClaims {
	f := &holdsClaims{}
	for _, field := range slices.Sorted(maps.Keys(fields)) {
		for _, pkg := range slices.Sorted(maps.Keys(fields[field])) {
			f.Claims = append(f.Claims, claim{Field: field, Pkg: pkg, Pos: fields[field][pkg]})
		}
	}
	return f
}

// checkHoldsClaims reports a HoldableField's Holds called from a second package, outside tests: a field has one
// claimant per store, and one package claims it. Analyzers run a package at a time, so each package exports, as a
// holdsClaims fact, the claims it and its imports make. A package reports a field a claim it sees through one import
// and a claim it makes, or sees through another import, disagree on, unless one import already sees them disagree,
// and so already reported them: two claimants of a field are reported in the first package that sees both, at its own
// Holds call if it's one of them. Two claimants no package imports both of aren't seen.
func checkHoldsClaims(c *checker) {
	pass := c.pass
	own := map[string]map[string]string{}
	calls := map[string]*ast.CallExpr{}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(pass, call.Pos()) {
			return
		}
		field, ok := heldField(c, call)
		if !ok {
			return
		}
		if _, seen := calls[field]; !seen {
			calls[field] = call
			own[field] = map[string]string{pkgPath(pass.Pkg): pass.Fset.Position(call.Pos()).String()}
		}
	})
	// seen is every claim the package and its imports make; covered is the most claimants of a field one import sees,
	// which it reported if they're more than one.
	seen := map[string]map[string]string{}
	covered := map[string]int{}
	merge := func(claims map[string]map[string]string) {
		for field, pkgs := range claims {
			if seen[field] == nil {
				seen[field] = map[string]string{}
			}
			maps.Copy(seen[field], pkgs)
		}
	}
	for _, imp := range pass.Pkg.Imports() {
		var fact holdsClaims
		if !pass.ImportPackageFact(imp, &fact) {
			continue
		}
		fields := fact.fields()
		for field, pkgs := range fields {
			covered[field] = max(covered[field], len(pkgs))
		}
		merge(fields)
	}
	merge(own)
	for _, field := range slices.Sorted(maps.Keys(seen)) {
		pkgs := seen[field]
		if len(pkgs) < 2 || covered[field] == len(pkgs) {
			continue
		}
		var others []string
		for _, pkg := range slices.Sorted(maps.Keys(pkgs)) {
			if pkg != pkgPath(pass.Pkg) || calls[field] == nil {
				others = append(others, pkg+" ("+pkgs[pkg]+")")
			}
		}
		sort.Strings(others)
		if call, ok := calls[field]; ok {
			c.reportf(call.Pos(), "%s's Holds is claimed by another package, %s: one package claims a field's holds", field, strings.Join(others, ", "))
		} else if len(pass.Files) > 0 {
			c.reportf(pass.Files[0].Package, "%s's Holds is claimed by more than one package, %s: one package claims a field's holds", field, strings.Join(others, ", "))
		}
	}
	if len(seen) > 0 {
		pass.ExportPackageFact(claimsOf(seen))
	}
}

// heldField returns the field a call of a HoldableField's Holds is made on, named by the package path of the variable
// its selector chain starts from and the chain, if the chain is one of package variables and fields.
func heldField(c *checker, call *ast.CallExpr) (string, bool) {
	fn, ok := typeutil.Callee(c.pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Name() != "Holds" || fn.Pkg() == nil || fn.Pkg().Path() != statePkg {
		return "", false
	}
	recv := fn.Type().(*types.Signature).Recv()
	if recv == nil || !named(recv.Type(), statePkg, "HoldableField") {
		return "", false
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	var chain []string
	e := ast.Unparen(sel.X)
	for {
		switch x := e.(type) {
		case *ast.SelectorExpr:
			if s, ok := c.pass.TypesInfo.Selections[x]; ok && s.Kind() == types.FieldVal {
				chain = append([]string{x.Sel.Name}, chain...)
				e = ast.Unparen(x.X)
				continue
			}
			// A qualified identifier, pkg.Var.
			if v, ok := c.pass.TypesInfo.Uses[x.Sel].(*types.Var); ok && v.Pkg() != nil && v.Parent() == v.Pkg().Scope() {
				return v.Pkg().Path() + "." + strings.Join(append([]string{v.Name()}, chain...), "."), true
			}
			return "", false
		case *ast.Ident:
			if v, ok := c.pass.TypesInfo.Uses[x].(*types.Var); ok && v.Pkg() != nil && v.Parent() == v.Pkg().Scope() {
				return pkgPath(v.Pkg()) + "." + strings.Join(append([]string{v.Name()}, chain...), "."), true
			}
			return "", false
		default:
			return "", false
		}
	}
}
