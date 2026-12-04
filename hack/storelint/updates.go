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
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

// getsKey is the fact of a pkg/state or pkg/cluster Get that returns a store Reader's Get of a key computed from its
// parameters, such as cluster.NodeClasses.Get, which Gets ref.Name: Key is that key, with each parameter written $i.
type getsKey struct{ Key string }

func (*getsKey) AFact()         {}
func (*getsKey) String() string { return "getsKey" }

// updatesEntry is the fact of a function that Updates, through an intent handle, the entry it's passed as its
// parameter Entry, at a key computed from its parameters, Key, with each parameter written $i, such as
// cluster.InstanceTypePublisher.Publish: its callers' calls are checked as the Update.
type updatesEntry struct {
	Entry int
	Key   string
}

func (*updatesEntry) AFact()         {}
func (*updatesEntry) String() string { return "updatesEntry" }

// checkUpdatedEntries reports, outside pkg/state and tests, an intent handle's Update(key, &e) whose e doesn't come,
// in the innermost function the Update is in, from a Get of the same key: the last assignment of e before the Update
// is a Get of a pkg/state or pkg/cluster Reader, or a handle that embeds one, by the same key expression, or an earlier
// Update of the same key wrote e back. A function that Updates the entry it's passed, at a key computed from its
// parameters, carries the updatesEntry fact, and each of its calls is checked as the Update, one level up; an Update*
// method of a type that holds a handle, which passes its own entry on, is the handle's Update, and its calls are
// checked instead.
func (in *intents) checkUpdatedEntries() {
	pass := in.pass
	if pass.Pkg.Path() == statePkg {
		return
	}
	exportGetsKeys(pass)
	type site struct {
		call       *ast.CallExpr
		key, entry ast.Expr
		// keyText is the Update's key as a caller's key would be written, for a call of an updatesEntry function.
		keyText string
		fn      ast.Node
		decl    *ast.FuncDecl
	}
	// The handles' Updates come first, which export the updatesEntry facts the calls of the package's own functions are
	// checked by.
	collect := func(followed bool) []site {
		var sites []site
		for _, f := range pass.Files {
			if isTest(pass, f.Pos()) {
				continue
			}
			var stack []ast.Node
			ast.Inspect(f, func(n ast.Node) bool {
				if n == nil {
					stack = stack[:len(stack)-1]
					return true
				}
				stack = append(stack, n)
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if in.handleUpdate(call) && len(call.Args) >= 2 {
					if followed {
						return true
					}
					sites = append(sites, site{call: call, key: call.Args[0], entry: call.Args[1], keyText: types.ExprString(call.Args[0]),
						fn: innermostFunc(stack), decl: enclosingFunc(stack)})
					return true
				}
				if fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func); ok && followed {
					var fact updatesEntry
					if pass.ImportObjectFact(fn.Origin(), &fact) && fact.Entry < len(call.Args) {
						sites = append(sites, site{call: call, entry: call.Args[fact.Entry], keyText: substitute(fact.Key, call.Args),
							fn: innermostFunc(stack), decl: enclosingFunc(stack)})
					}
				}
				return true
			})
		}
		return sites
	}
	for _, followed := range []bool{false, true} {
		for _, s := range collect(followed) {
			v, why := in.entryVar(s.entry)
			if v == nil {
				pass.Reportf(s.call.Pos(), "%s Updates %s, %s: Update an entry a Get of the same key returned in the same function", calleeText(s.call), types.ExprString(s.entry), why)
				continue
			}
			reason := in.entrySource(v, s.keyText, s.call, s.fn)
			if reason == "" {
				continue
			}
			if reason == passedIn && s.key != nil {
				if in.handleUpdateMethod(s.decl) && s.fn == ast.Node(s.decl) {
					continue
				}
				if key, ok := paramText(pass, s.key, s.decl); ok && s.fn == ast.Node(s.decl) {
					if fn, ok := pass.TypesInfo.Defs[s.decl.Name].(*types.Func); ok {
						if i, ok := paramIndexes(pass, s.decl)[v]; ok {
							pass.ExportObjectFact(fn, &updatesEntry{Entry: i, Key: key})
							continue
						}
					}
				}
			}
			pass.Reportf(s.call.Pos(), "%s Updates %s, %s: Update an entry a Get of %s returned in the same function", calleeText(s.call), types.ExprString(s.entry), reason, s.keyText)
		}
	}
}

const passedIn = "which it was passed"

// handleUpdate returns whether call is an intent handle's Update: state.Intent's Update, or an Update* method of a type
// that holds a handle.
func (in *intents) handleUpdate(call *ast.CallExpr) bool {
	fn, ok := typeutil.Callee(in.pass.TypesInfo, call).(*types.Func)
	if !ok || !strings.HasPrefix(fn.Name(), "Update") {
		return false
	}
	sig := fn.Type().(*types.Signature)
	if sig.Recv() == nil {
		return false
	}
	return named(sig.Recv().Type(), statePkg, "Intent") || len(in.handlesOf(sig.Recv().Type())) > 0
}

// handleUpdateMethod returns whether fd is an Update* method of a type that holds a handle: the handle's own Update.
func (in *intents) handleUpdateMethod(fd *ast.FuncDecl) bool {
	if fd == nil || fd.Recv == nil || !strings.HasPrefix(fd.Name.Name, "Update") || len(fd.Recv.List) != 1 {
		return false
	}
	return len(in.handlesOf(in.pass.TypesInfo.TypeOf(fd.Recv.List[0].Type))) > 0
}

// entryVar returns the variable an Update's entry argument names: e for &e, or a pointer variable, or the entry a
// pointer variable was defined as the address of. It returns nil, and why, for anything else.
func (in *intents) entryVar(arg ast.Expr) (*types.Var, string) {
	switch a := ast.Unparen(arg).(type) {
	case *ast.UnaryExpr:
		if a.Op == token.AND {
			if id, ok := ast.Unparen(a.X).(*ast.Ident); ok {
				if v, ok := in.pass.TypesInfo.Uses[id].(*types.Var); ok {
					return v, ""
				}
			}
			if _, ok := ast.Unparen(a.X).(*ast.CompositeLit); ok {
				return nil, "which it built"
			}
		}
	case *ast.Ident:
		v, ok := in.pass.TypesInfo.Uses[a].(*types.Var)
		if !ok {
			break
		}
		if d, ok := in.h.defs[v]; ok && !d.param && d.rhs != nil && d.index == 0 {
			if u, ok := ast.Unparen(d.rhs).(*ast.UnaryExpr); ok && u.Op == token.AND {
				return in.entryVar(u)
			}
		}
		return v, ""
	}
	return nil, "which is no variable's entry"
}

// entrySource returns "" if the last assignment of v before call, in fn, is a Get of key, or an Update of key wrote v
// back since; and otherwise why not.
func (in *intents) entrySource(v *types.Var, key string, call *ast.CallExpr, fn ast.Node) string {
	pass := in.pass
	var lastPos token.Pos
	var last ast.Node
	lastIndex := 0
	ast.Inspect(fn, func(n ast.Node) bool {
		if n == nil || n.Pos() >= call.Pos() {
			return n == nil || n.Pos() < call.Pos()
		}
		if lit, ok := n.(*ast.FuncLit); ok && ast.Node(lit) != fn {
			return false
		}
		switch n := n.(type) {
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if id, ok := ast.Unparen(lhs).(*ast.Ident); ok && pass.TypesInfo.ObjectOf(id) == v && n.Pos() > lastPos {
					last, lastPos, lastIndex = n, n.Pos(), i
				}
			}
		case *ast.ValueSpec:
			for i, id := range n.Names {
				if pass.TypesInfo.Defs[id] == v && n.Pos() > lastPos {
					last, lastPos, lastIndex = n, n.Pos(), i
				}
			}
		case *ast.RangeStmt:
			for _, e := range []ast.Expr{n.Key, n.Value} {
				if id, ok := e.(*ast.Ident); ok && pass.TypesInfo.ObjectOf(id) == v && n.Pos() > lastPos {
					last, lastPos = n, n.Pos()
				}
			}
		}
		return true
	})
	if last == nil {
		if d, ok := in.h.defs[v]; ok && d.param {
			return passedIn
		}
		return "which it didn't read in this function"
	}
	var rhs ast.Expr
	switch n := last.(type) {
	case *ast.RangeStmt:
		return "which it took from a range over a List or an index"
	case *ast.AssignStmt:
		rhs = rhsOf(n.Rhs, lastIndex)
	case *ast.ValueSpec:
		if len(n.Values) == 0 {
			return "which it built"
		}
		rhs = rhsOf(n.Values, lastIndex)
	}
	reason := "which it built or copied"
	if c, ok := ast.Unparen(rhs).(*ast.CallExpr); ok {
		switch got, isGet := in.getKey(c); {
		case isGet && got == key:
			return ""
		case isGet:
			reason = "which it read under the key " + got
		default:
			reason = "which " + calleeText(c) + " returned"
		}
	}
	// An earlier Update of the same key, since the assignment, wrote the committed entry back into v.
	written := false
	ast.Inspect(fn, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok || written || c.Pos() <= lastPos || c.Pos() >= call.Pos() || !in.handleUpdate(c) || len(c.Args) < 2 {
			return !written
		}
		if ev, _ := in.entryVar(c.Args[1]); ev == v && types.ExprString(c.Args[0]) == key {
			written = true
		}
		return !written
	})
	if written {
		return ""
	}
	return reason
}

// rhsOf returns the expression the i-th variable of an assignment or declaration gets its value from.
func rhsOf(rhs []ast.Expr, i int) ast.Expr {
	if len(rhs) == 1 {
		return rhs[0]
	}
	if i < len(rhs) {
		return rhs[i]
	}
	return nil
}

// getKey returns the key a Get of a pkg/state or pkg/cluster type reads, as its text, and whether call is one: its
// first argument, or, for a Get with the getsKey fact, the key it computes from its arguments.
func (in *intents) getKey(call *ast.CallExpr) (string, bool) {
	fn, ok := typeutil.Callee(in.pass.TypesInfo, call).(*types.Func)
	if !ok || fn.Name() != "Get" || len(call.Args) == 0 {
		return "", false
	}
	sig := fn.Type().(*types.Signature)
	if sig.Recv() == nil || fn.Pkg() == nil || !holdsState(fn.Pkg().Path()) {
		return "", false
	}
	var fact getsKey
	if in.pass.ImportObjectFact(fn.Origin(), &fact) {
		return substitute(fact.Key, call.Args), true
	}
	return types.ExprString(call.Args[0]), true
}

// exportGetsKeys exports the getsKey fact of each Get method of the package that returns a Reader's Get of a key
// computed from its parameters.
func exportGetsKeys(pass *analysis.Pass) {
	if !holdsState(pass.Pkg.Path()) {
		return
	}
	for _, f := range pass.Files {
		if isTest(pass, f.Pos()) {
			continue
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Recv == nil || fd.Name.Name != "Get" || fd.Body == nil {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				ret, ok := n.(*ast.ReturnStmt)
				if !ok || len(ret.Results) != 1 {
					return true
				}
				call, ok := ast.Unparen(ret.Results[0]).(*ast.CallExpr)
				if !ok || len(call.Args) == 0 {
					return true
				}
				callee, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
				if !ok || callee.Name() != "Get" || callee.Pkg() == nil || callee.Pkg().Path() != statePkg {
					return true
				}
				if key, ok := paramText(pass, call.Args[0], fd); ok {
					if fn, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func); ok {
						pass.ExportObjectFact(fn, &getsKey{Key: key})
					}
				}
				return false
			})
		}
	}
}

// paramText writes e with each parameter of fd as $i, and returns whether e is a parameter or a field selection of
// one, which a caller's argument can stand in for.
func paramText(pass *analysis.Pass, e ast.Expr, fd *ast.FuncDecl) (string, bool) {
	if fd == nil {
		return "", false
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.Ident:
		if i, ok := paramIndexes(pass, fd)[pass.TypesInfo.Uses[e]]; ok {
			return "$" + strconv.Itoa(i), true
		}
	case *ast.SelectorExpr:
		if x, ok := paramText(pass, e.X, fd); ok {
			return x + "." + e.Sel.Name, true
		}
	}
	return "", false
}

// substitute writes a key computed from a function's parameters, with each $i, in terms of a call's arguments.
func substitute(key string, args []ast.Expr) string {
	parts := strings.SplitN(key, ".", 2)
	i, err := strconv.Atoi(strings.TrimPrefix(parts[0], "$"))
	if err != nil || !strings.HasPrefix(parts[0], "$") || i >= len(args) {
		return key
	}
	text := types.ExprString(args[i])
	if len(parts) == 2 {
		text += "." + parts[1]
	}
	return text
}

// calleeText writes the function a call calls.
func calleeText(call *ast.CallExpr) string { return types.ExprString(call.Fun) }
