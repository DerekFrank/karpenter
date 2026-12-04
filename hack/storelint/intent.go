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
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"sort"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

// intentConstructor is the fact of a function that builds an intent handle from the store and the field func it's
// passed, such as pkg/cluster/internal/intent's New: a call of it builds a handle, as a call of state.NewIntent does.
type intentConstructor struct{ Store, Field int }

func (*intentConstructor) AFact()         {}
func (*intentConstructor) String() string { return "intentConstructor" }

// handles is the fact of a type that holds an intent handle, such as cluster.DriftWindows: a field of it is built as
// the handle of each of Fields, an intent field named by its Intent type and its field, such as
// "sigs.k8s.io/karpenter/pkg/cluster.NodePoolIntent.DriftWindow". A package holds the handle of a field if it builds
// the handle or declares a variable, a field or a parameter of a type that holds it.
type handles struct{ Fields []string }

func (*handles) AFact()         {}
func (*handles) String() string { return "handles" }

// intentHandles is the fact of a package that builds intent handles: where it builds the handle of each intent field of
// each store type, by the store type and the field, sorted by them.
type intentHandles struct{ Built []builtHandle }

// builtHandle is where a package builds the handle of an intent field of a store type.
type builtHandle struct{ Key, At string }

func (*intentHandles) AFact()         {}
func (*intentHandles) String() string { return "intentHandles" }

// construction is a call that builds an intent handle: a state.NewIntent, or a call of an intentConstructor.
type construction struct {
	call *ast.CallExpr
	// field is the intent field the handle writes, or "" if its field func can't be resolved.
	field string
	// store is the type of the store the handle writes.
	store string
}

// intents is what the package knows of its intent handles: the handles it builds, the variables and fields each is
// stored in, and the intent fields it holds a handle of.
type intents struct {
	pass *analysis.Pass
	h    *held
	// vars are the variables and fields a handle is stored in, and the fields of the handles each holds.
	vars map[types.Object][]string
	// held are the intent fields the package holds a handle of.
	held map[string]bool
}

// checkIntents builds the facts of the package's intent constructors and handle types, reports a second handle of one
// intent field of one store type, and reports writes of an entry's Intent outside its handle.
func checkIntents(pass *analysis.Pass, h *held) {
	exportIntentConstructors(pass)
	in := &intents{pass: pass, h: h, vars: map[types.Object][]string{}, held: map[string]bool{}}
	constructions := in.constructions()
	in.recordHandles(constructions)
	checkOneHandle(pass, constructions)
	in.collectHeld()
	in.checkWrites()
	in.checkUpdatedEntries()
}

// constructorOf returns the store and field argument indexes of call, if it builds an intent handle.
func constructorOf(pass *analysis.Pass, call *ast.CallExpr) (store, field int, ok bool) {
	fn, isFunc := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	if !isFunc {
		return 0, 0, false
	}
	if name, ok := builder(pass, call); ok && name == "NewIntent" {
		return 0, 1, true
	}
	var fact intentConstructor
	if fn.Pkg() != nil && pass.ImportObjectFact(fn.Origin(), &fact) {
		return fact.Store, fact.Field, true
	}
	return 0, 0, false
}

// exportIntentConstructors exports the intentConstructor fact of each function of the package that passes its own
// parameters as the store and the field func of a call that builds an intent handle.
func exportIntentConstructors(pass *analysis.Pass) {
	for changed := true; changed; {
		changed = false
		for _, f := range pass.Files {
			if isTest(pass, f.Pos()) {
				continue
			}
			for _, decl := range f.Decls {
				fd, ok := decl.(*ast.FuncDecl)
				if !ok || fd.Body == nil {
					continue
				}
				obj, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func)
				if !ok || pass.ImportObjectFact(obj, new(intentConstructor)) {
					continue
				}
				params := paramIndexes(pass, fd)
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					store, field, ok := constructorOf(pass, call)
					if !ok || len(call.Args) <= max(store, field) {
						return true
					}
					s, sok := params[paramOf(pass, call.Args[store])]
					fi, fok := params[paramOf(pass, call.Args[field])]
					if sok && fok {
						pass.ExportObjectFact(obj, &intentConstructor{Store: s, Field: fi})
						changed = true
						return false
					}
					return true
				})
			}
		}
	}
}

// paramIndexes returns the index of each parameter of fd.
func paramIndexes(pass *analysis.Pass, fd *ast.FuncDecl) map[types.Object]int {
	params := map[types.Object]int{}
	i := 0
	for _, field := range fd.Type.Params.List {
		for _, name := range field.Names {
			params[pass.TypesInfo.Defs[name]] = i
			i++
		}
		if len(field.Names) == 0 {
			i++
		}
	}
	return params
}

// paramOf returns the object e names, if it's an identifier.
func paramOf(pass *analysis.Pass, e ast.Expr) types.Object {
	if id, ok := ast.Unparen(e).(*ast.Ident); ok {
		return pass.TypesInfo.Uses[id]
	}
	return nil
}

// constructions returns the calls outside tests that build an intent handle, other than those of an intentConstructor
// passing its own parameters on.
func (in *intents) constructions() []construction {
	var out []construction
	for _, f := range in.pass.Files {
		if isTest(in.pass, f.Pos()) {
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
			store, field, ok := constructorOf(in.pass, call)
			if !ok || len(call.Args) <= max(store, field) {
				return true
			}
			if fd := enclosingFunc(stack); fd != nil {
				if obj, ok := in.pass.TypesInfo.Defs[fd.Name].(*types.Func); ok && in.pass.ImportObjectFact(obj, new(intentConstructor)) {
					return true
				}
			}
			t, body := fieldFunc(in.pass, call.Args[field], stack)
			out = append(out, construction{
				call:  call,
				field: fieldFuncTarget(in.pass, t, body),
				store: typeKey(in.pass.TypesInfo.TypeOf(call.Args[store])),
			})
			return true
		})
	}
	return out
}

// fieldFuncTarget returns the intent field a field func func(i *I) *state.Intended[V] { return &i.X } points to, as
// I.X, or "" if it returns anything else.
func fieldFuncTarget(pass *analysis.Pass, t *ast.FuncType, body *ast.BlockStmt) string {
	if t == nil || t.Params == nil || len(t.Params.List) != 1 || len(t.Params.List[0].Names) != 1 || len(body.List) != 1 {
		return ""
	}
	ret, ok := body.List[0].(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		return ""
	}
	u, ok := ast.Unparen(ret.Results[0]).(*ast.UnaryExpr)
	if !ok || u.Op != token.AND {
		return ""
	}
	param := pass.TypesInfo.Defs[t.Params.List[0].Names[0]]
	// The field is the first selection of the parameter: &i.X, or &i.X.Y for a field nested in X.
	e := ast.Unparen(u.X)
	for {
		sel, ok := e.(*ast.SelectorExpr)
		if !ok {
			return ""
		}
		if id, ok := ast.Unparen(sel.X).(*ast.Ident); ok && pass.TypesInfo.Uses[id] == param {
			return intentField(pass, sel)
		}
		e = ast.Unparen(sel.X)
	}
}

// intentField returns the intent field sel selects, as its struct type and its name, or "".
func intentField(pass *analysis.Pass, sel *ast.SelectorExpr) string {
	s, ok := pass.TypesInfo.Selections[sel]
	if !ok || s.Kind() != types.FieldVal {
		return ""
	}
	return typeKey(s.Recv()) + "." + sel.Sel.Name
}

// typeKey names t, or what it points to, by its package path.
func typeKey(t types.Type) string {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	return types.TypeString(types.Unalias(t), func(p *types.Package) string { return p.Path() })
}

// recordHandles records the variable or field each handle the package builds is stored in, and exports the handles fact
// of each type of the package whose field one is stored in.
func (in *intents) recordHandles(constructions []construction) {
	byCall := map[*ast.CallExpr]string{}
	for _, c := range constructions {
		if c.field != "" {
			byCall[c.call] = c.field
			in.held[c.field] = true
		}
	}
	types_ := map[*types.TypeName]map[string]bool{}
	record := func(obj types.Object, owner types.Type, field string) {
		if obj == nil {
			return
		}
		in.vars[obj] = append(in.vars[obj], field)
		if owner == nil {
			return
		}
		if p, ok := types.Unalias(owner).(*types.Pointer); ok {
			owner = p.Elem()
		}
		if n, ok := types.Unalias(owner).(*types.Named); ok && n.Obj().Pkg() == in.pass.Pkg && n.Obj().Parent() == in.pass.Pkg.Scope() {
			if types_[n.Origin().Obj()] == nil {
				types_[n.Origin().Obj()] = map[string]bool{}
			}
			types_[n.Origin().Obj()][field] = true
		}
	}
	for _, f := range in.pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.CompositeLit:
				for _, elt := range n.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					call, ok := ast.Unparen(kv.Value).(*ast.CallExpr)
					if field, built := byCall[call]; ok && built {
						if key, ok := kv.Key.(*ast.Ident); ok {
							record(in.pass.TypesInfo.ObjectOf(key), in.pass.TypesInfo.TypeOf(n), field)
						}
					}
				}
			case *ast.AssignStmt:
				if len(n.Lhs) != len(n.Rhs) {
					return true
				}
				for i, rhs := range n.Rhs {
					call, ok := ast.Unparen(rhs).(*ast.CallExpr)
					field, built := byCall[call]
					if !ok || !built {
						continue
					}
					switch lhs := ast.Unparen(n.Lhs[i]).(type) {
					case *ast.Ident:
						record(in.pass.TypesInfo.ObjectOf(lhs), nil, field)
					case *ast.SelectorExpr:
						if s, ok := in.pass.TypesInfo.Selections[lhs]; ok && s.Kind() == types.FieldVal {
							record(s.Obj(), s.Recv(), field)
						}
					}
				}
			case *ast.ValueSpec:
				for i, v := range n.Values {
					if call, ok := ast.Unparen(v).(*ast.CallExpr); ok && i < len(n.Names) {
						if field, built := byCall[call]; built {
							record(in.pass.TypesInfo.Defs[n.Names[i]], nil, field)
						}
					}
				}
			}
			return true
		})
	}
	for tn, fields := range types_ {
		in.pass.ExportObjectFact(tn, &handles{Fields: sortedKeys(fields)})
	}
}

func sortedKeys(m map[string]bool) []string {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// checkOneHandle reports a handle of an intent field of a store type the package, or a package it imports, builds
// already, and exports where the package builds each.
func checkOneHandle(pass *analysis.Pass, constructions []construction) {
	built := map[string]string{}
	for _, fact := range pass.AllPackageFacts() {
		if f, ok := fact.Fact.(*intentHandles); ok && fact.Package != pass.Pkg {
			for _, b := range f.Built {
				built[b.Key] = b.At
			}
		}
	}
	sort.Slice(constructions, func(i, j int) bool { return constructions[i].call.Pos() < constructions[j].call.Pos() })
	var own []builtHandle
	for _, c := range constructions {
		if c.field == "" {
			continue
		}
		key := c.store + " " + c.field
		if first, ok := built[key]; ok {
			pass.Reportf(c.call.Pos(), "a second handle of %s on %s: each intent field has one handle, built once (first at %s)", shortField(c.field), shortType(c.store), first)
			continue
		}
		posn := pass.Fset.Position(c.call.Pos())
		built[key] = fmt.Sprintf("%s:%d", filepath.Join(filepath.Base(filepath.Dir(posn.Filename)), filepath.Base(posn.Filename)), posn.Line)
		own = append(own, builtHandle{Key: key, At: built[key]})
	}
	sort.Slice(own, func(i, j int) bool { return own[i].Key < own[j].Key })
	if len(own) > 0 {
		pass.ExportPackageFact(&intentHandles{Built: own})
	}
}

// shortField drops the package path from an intent field.
func shortField(field string) string { return field[strings.LastIndex(field, "/")+1:] }

// shortType drops the package paths from a type.
func shortType(t string) string {
	// Keep the type's punctuation, dropping each qualified name's package path.
	var b, word strings.Builder
	flush := func() {
		w := word.String()
		if i := strings.LastIndex(w, "/"); i >= 0 {
			w = w[i+1:]
		}
		b.WriteString(w)
		word.Reset()
	}
	for _, r := range t {
		switch r {
		case '[', ']', ',', ' ', '*':
			flush()
			b.WriteRune(r)
		default:
			word.WriteRune(r)
		}
	}
	flush()
	return b.String()
}

// collectHeld adds to the fields the package holds a handle of those of the types of its variables, fields and
// parameters that hold handles.
func (in *intents) collectHeld() {
	for id, obj := range in.pass.TypesInfo.Defs {
		v, ok := obj.(*types.Var)
		if !ok || isTest(in.pass, id.Pos()) {
			continue
		}
		for _, field := range in.handlesOf(v.Type()) {
			in.held[field] = true
		}
	}
}

// handlesOf returns the intent fields a value of type t holds handles of: t's, or what it points to, holds, or of its
// elements.
func (in *intents) handlesOf(t types.Type) []string {
	for {
		switch u := types.Unalias(t).(type) {
		case *types.Pointer:
			t = u.Elem()
		case *types.Slice:
			t = u.Elem()
		case *types.Map:
			t = u.Elem()
		case *types.Named:
			var fact handles
			if u.Obj().Pkg() != nil && in.pass.ImportObjectFact(u.Origin().Obj(), &fact) {
				return fact.Fields
			}
			return nil
		default:
			return nil
		}
	}
}

// write is an assignment of an intent field of an entry, or a call of a helper that writes one.
type write struct {
	pos   token.Pos
	expr  ast.Expr
	field string
	// base is the entry, or the pointer to it, the write goes through.
	base ast.Expr
	// fn is the innermost function the write is in, and decl the declaration around it.
	fn   ast.Node
	decl *ast.FuncDecl
}

// checkWrites reports a write of an entry's intent field, outside tests, in a package that holds no handle of the
// field, or with no Update of the field's handle after it in the innermost function it's in. A write through an entry
// its function is passed, with no Update after it, makes the function a helper, whose calls are writes in turn.
func (in *intents) checkWrites() {
	var writes []write
	for _, f := range in.pass.Files {
		if isTest(in.pass, f.Pos()) {
			continue
		}
		var stack []ast.Node
		ast.Inspect(f, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return true
			}
			stack = append(stack, n)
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
				if field, base, ok := in.h.intentWrite(l, 0); ok && field != "" {
					writes = append(writes, write{pos: l.Pos(), expr: l, field: field, base: base, fn: innermostFunc(stack), decl: enclosingFunc(stack)})
				}
			}
			return true
		})
	}
	helpers := map[*types.Func][]write{}
	var checked []write
	for len(writes) > 0 {
		var next []write
		for _, w := range writes {
			if in.updatedAfter(w) {
				continue
			}
			if fn := in.helperOf(w); fn != nil {
				if _, seen := helpers[fn]; !seen {
					next = append(next, in.callsOf(fn, w.field)...)
				}
				helpers[fn] = append(helpers[fn], w)
				continue
			}
			checked = append(checked, w)
		}
		writes = next
	}
	for _, w := range checked {
		name := shortField(w.field)
		if !in.held[w.field] {
			in.pass.Reportf(w.pos, "%s writes the intent %s in a package that holds no handle of it: only its handle's holder writes an intent", types.ExprString(w.expr), name)
			continue
		}
		in.pass.Reportf(w.pos, "%s writes the intent %s with no Update of its handle after it: change a copy the store's Get returned, then Update it through the handle", types.ExprString(w.expr), name)
	}
}

// helperOf returns the function a write is a helper's write in: one through an entry the function is passed, in its
// declaration's own body.
func (in *intents) helperOf(w write) *types.Func {
	if w.decl == nil || w.fn != ast.Node(w.decl) {
		return nil
	}
	id, ok := ast.Unparen(w.base).(*ast.Ident)
	if !ok {
		return nil
	}
	v, ok := in.pass.TypesInfo.Uses[id].(*types.Var)
	if !ok {
		return nil
	}
	if d, ok := in.h.defs[v]; !ok || !d.param {
		return nil
	}
	fn, _ := in.pass.TypesInfo.Defs[w.decl.Name].(*types.Func)
	return fn
}

// callsOf returns the calls of fn in the package, outside tests, as writes of field.
func (in *intents) callsOf(fn *types.Func, field string) []write {
	var out []write
	for _, f := range in.pass.Files {
		if isTest(in.pass, f.Pos()) {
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
			if callee, ok := typeutil.Callee(in.pass.TypesInfo, call).(*types.Func); !ok || callee.Origin() != fn {
				return true
			}
			var base ast.Expr = call
			for _, arg := range call.Args {
				if holdsEntry(in.pass.TypesInfo.TypeOf(arg)) {
					base = arg
					if u, ok := ast.Unparen(arg).(*ast.UnaryExpr); ok && u.Op == token.AND {
						base = u.X
					}
				}
			}
			out = append(out, write{pos: call.Pos(), expr: call, field: field, base: base, fn: innermostFunc(stack), decl: enclosingFunc(stack)})
			return true
		})
	}
	return out
}

// updatedAfter returns whether the innermost function w is in calls an Update of the handle of w's field after w.
func (in *intents) updatedAfter(w write) bool {
	var body ast.Node
	switch fn := w.fn.(type) {
	case *ast.FuncDecl:
		body = fn.Body
	case *ast.FuncLit:
		body = fn.Body
	}
	if body == nil {
		return false
	}
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if found || !ok || call.Pos() <= w.pos {
			return !found
		}
		if in.updates(call, w.field) {
			found = true
		}
		return !found
	})
	return found
}

// updates returns whether call is an Update of the handle of field: state.Intent's Update on a variable or field the
// package stores that handle in, or an Update method of a type that holds it, such as cluster.DriftWindows.
func (in *intents) updates(call *ast.CallExpr, field string) bool {
	fn, ok := typeutil.Callee(in.pass.TypesInfo, call).(*types.Func)
	if !ok || !strings.HasPrefix(fn.Name(), "Update") {
		return false
	}
	sig := fn.Type().(*types.Signature)
	if sig.Recv() == nil {
		return false
	}
	if named(sig.Recv().Type(), statePkg, "Intent") {
		sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
		if !ok {
			return false
		}
		obj := objectOf(in.pass, sel.X)
		for _, f := range in.vars[obj] {
			if f == field {
				return true
			}
		}
		return false
	}
	for _, f := range in.handlesOf(sig.Recv().Type()) {
		if f == field {
			return true
		}
	}
	return false
}

// intentWrite returns the intent field an assignment to e writes, as I.X, and the entry, or the pointer to it, it
// writes through, if e is an entry's Intent or a part of it: e.Intent.X, e.Intent.X.Value, a local defined as &e.Intent
// or &e.Intent.X, or a part of one. The field is "" for e.Intent itself.
func (h *held) intentWrite(e ast.Expr, depth int) (field string, base ast.Expr, ok bool) {
	return h.entryPartWrite(e, "Intent", depth)
}

// entryPartWrite returns what intentWrite does, for the part of an entry named part: its Intent or its Derived.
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

// innermostFunc returns the innermost function declaration or literal of stack.
func innermostFunc(stack []ast.Node) ast.Node {
	for i := len(stack) - 1; i >= 0; i-- {
		switch fn := stack[i].(type) {
		case *ast.FuncDecl, *ast.FuncLit:
			return fn
		}
	}
	return nil
}
