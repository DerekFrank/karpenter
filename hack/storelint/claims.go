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
	"go/constant"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/buildssa"
	"golang.org/x/tools/go/ssa"
)

// reserveCount is the fact of a function whose parameters Params, by their index in its signature, are the n of a
// state.Earmark.Reserve, or of another function with the fact, such as cluster.NodePools.ReserveReplacements' wanted:
// the most claims its caller wants.
type reserveCount struct{ Params []int }

func (*reserveCount) AFact()         {}
func (*reserveCount) String() string { return "reserveCount" }

// checkClaims exports the reserveCount fact of the package's functions, and, outside pkg/state and tests, reports a
// Reserve* whose claims a path drops, and a Reserve whose n is computed from a store read.
func checkClaims(pass *analysis.Pass) {
	ssaInfo := pass.ResultOf[buildssa.Analyzer].(*buildssa.SSA)
	exportReserveCounts(pass, ssaInfo)
	if pass.Pkg.Path() == statePkg {
		return
	}
	for _, fn := range ssaInfo.SrcFuncs {
		if fn.Blocks == nil || isTest(pass, fn.Pos()) {
			continue
		}
		for _, b := range fn.Blocks {
			for _, instr := range b.Instrs {
				call, ok := instr.(*ssa.Call)
				if !ok {
					continue
				}
				checkReserveCount(pass, call)
				if name, ok := reservesClaims(call); ok {
					checkReservation(pass, call, name)
				}
			}
		}
	}
}

// reservesClaims returns the name of the Reserve* function or method call calls, if one of its results holds claims.
func reservesClaims(call *ssa.Call) (string, bool) {
	name := calleeName(call)
	if !strings.HasPrefix(name, "Reserve") {
		return "", false
	}
	t := call.Type()
	if tuple, ok := t.(*types.Tuple); ok {
		for i := range tuple.Len() {
			if holdsClaims(tuple.At(i).Type()) {
				return name, true
			}
		}
		return "", false
	}
	return name, holdsClaims(t)
}

// holdsClaims returns whether t is a *state.Claim or a *state.Hold, a slice or array of them, or a struct with a field
// that holds them, such as cluster.Reservation, under any names.
func holdsClaims(t types.Type) bool {
	for range 4 {
		switch u := types.Unalias(t).Underlying().(type) {
		case *types.Pointer:
			return named(u, statePkg, "Claim") || named(u, statePkg, "Hold")
		case *types.Slice:
			t = u.Elem()
		case *types.Array:
			t = u.Elem()
		case *types.Struct:
			for i := range u.NumFields() {
				if holdsClaims(u.Field(i).Type()) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// claimFlow is what a function does with the claims one Reserve* call returns: the values that hold them, the
// instructions that end the function's hold on them, and the branches on which it holds none.
type claimFlow struct {
	// values hold the claims, or the address of a local that does.
	values map[ssa.Value]bool
	// lengths are computed from how many claims there are.
	lengths map[ssa.Value]bool
	// ends release, bind, return, store or pass on the claims, or branch on how many there are, as a loop over them does.
	ends map[ssa.Instruction]bool
	// empty are the branches, by the block they leave and the block they enter, taken when there are no claims.
	empty map[[2]*ssa.BasicBlock]bool
}

// checkReservation reports a Reserve* call whose claims a path from it drops: one that reaches a return, or the call
// again in a loop, with none of the claims released, bound, returned, stored on a field or passed on. It's
// approximate. The claims are followed through locals, conversions, slicing and indexing, and a branch on whether
// there are none (c == nil, len(c) == 0) is taken as holding none; any call they're passed to, append among them,
// takes them over, and a branch on how many there are, such as a loop over them, is taken as handling them. A path
// that panics drops nothing.
func checkReservation(pass *analysis.Pass, call *ssa.Call, name string) {
	f := &claimFlow{values: map[ssa.Value]bool{}, lengths: map[ssa.Value]bool{}, ends: map[ssa.Instruction]bool{}, empty: map[[2]*ssa.BasicBlock]bool{}}
	var roots []ssa.Value
	if _, ok := call.Type().(*types.Tuple); ok {
		for _, r := range *call.Referrers() {
			if e, ok := r.(*ssa.Extract); ok && holdsClaims(e.Type()) {
				roots = append(roots, e)
			}
		}
	} else {
		roots = append(roots, call)
	}
	for _, r := range roots {
		f.follow(r)
	}
	if dropped, at := f.dropped(call); dropped {
		where := "on a path back to the call, in a loop"
		switch {
		case at == returnsImplicitly:
			where = "on a path to the end of the function"
		case at.IsValid():
			where = "on a path to the return at line " + itoa(pass.Fset.Position(at).Line)
		}
		pass.Reportf(call.Pos(), "the claims %s returns are dropped %s: release or bind them, return them, store them or pass them on, on every path", name, where)
	}
}

// returnsImplicitly is where dropped says a path drops the claims when it reaches a return with no position: the end of
// a function with no results.
const returnsImplicitly = token.Pos(-1)

func itoa(i int) string { return constant.MakeInt64(int64(i)).String() }

// follow adds v to the values that hold the claims, and follows its uses.
func (f *claimFlow) follow(v ssa.Value) {
	if f.values[v] {
		return
	}
	f.values[v] = true
	refs := v.Referrers()
	if refs == nil {
		return
	}
	for _, r := range *refs {
		switch r := r.(type) {
		case *ssa.Phi, *ssa.ChangeType, *ssa.Convert, *ssa.MultiConvert, *ssa.Slice, *ssa.Index, *ssa.IndexAddr:
			f.follow(r.(ssa.Value))
		case *ssa.UnOp:
			if r.Op == token.MUL {
				f.follow(r)
			}
		case *ssa.Store:
			if r.Val != v {
				continue
			}
			if alloc, ok := r.Addr.(*ssa.Alloc); ok {
				f.follow(alloc)
				continue
			}
			f.ends[r] = true
		case *ssa.Call:
			f.called(r, &r.Call, v)
		case *ssa.Defer:
			f.ends[r] = true
		case *ssa.Go:
			f.ends[r] = true
		case *ssa.BinOp:
			f.compared(r, v)
		case *ssa.DebugRef:
		default:
			// A return, a send, a map update, a closure binding or an interface conversion.
			f.ends[r] = true
		}
	}
}

// called records a call v is passed to: len or cap counts the claims, and any other call ends the function's hold on
// them, a Release or a Bind among them.
func (f *claimFlow) called(instr *ssa.Call, call *ssa.CallCommon, v ssa.Value) {
	if b, ok := call.Value.(*ssa.Builtin); ok && (b.Name() == "len" || b.Name() == "cap") {
		f.length(instr)
		return
	}
	f.ends[instr] = true
}

// length adds v to the values computed from how many claims there are, and follows its uses.
func (f *claimFlow) length(v ssa.Value) {
	if f.lengths[v] {
		return
	}
	f.lengths[v] = true
	refs := v.Referrers()
	if refs == nil {
		return
	}
	for _, r := range *refs {
		switch r := r.(type) {
		case *ssa.BinOp:
			f.compared(r, v)
		case *ssa.Phi, *ssa.Convert, *ssa.ChangeType:
			f.length(r.(ssa.Value))
		case *ssa.Slice:
			// A slice of another slice as long as the claims, such as the candidates the claims replace.
			if r.High == v {
				f.sliced(r)
			}
		}
	}
}

// sliced follows a slice as long as the claims: its length counts them.
func (f *claimFlow) sliced(s ssa.Value) {
	refs := s.Referrers()
	if refs == nil {
		return
	}
	for _, r := range *refs {
		if call, ok := r.(*ssa.Call); ok {
			if b, ok := call.Call.Value.(*ssa.Builtin); ok && b.Name() == "len" {
				f.length(call)
			}
		}
	}
}

// compared records a comparison of the claims, or of how many there are: against nil or zero, it decides whether
// there are none, and the branch it takes when there are none holds none; against anything else, it decides how many
// to handle, as a loop over them does, and handles them.
func (f *claimFlow) compared(op *ssa.BinOp, v ssa.Value) {
	other := op.Y
	flipped := false
	if op.Y == v {
		other, flipped = op.X, true
	}
	if f.lengths[other] || f.values[other] {
		return
	}
	c, isConst := other.(*ssa.Const)
	var noneWhenTrue, decided bool
	switch {
	case isConst && c.IsNil():
		noneWhenTrue, decided = op.Op == token.EQL, op.Op == token.EQL || op.Op == token.NEQ
	case isConst && f.lengths[v] && c.Value != nil && c.Value.Kind() == constant.Int:
		n, _ := constant.Int64Val(c.Value)
		o := op.Op
		if flipped {
			o = flip(o)
		}
		switch {
		case n == 0 && (o == token.EQL || o == token.LEQ):
			noneWhenTrue, decided = true, true
		case n == 1 && o == token.LSS:
			noneWhenTrue, decided = true, true
		case n == 0 && (o == token.NEQ || o == token.GTR):
			noneWhenTrue, decided = false, true
		case n == 1 && o == token.GEQ:
			noneWhenTrue, decided = false, true
		}
	}
	refs := op.Referrers()
	if refs == nil {
		return
	}
	for _, r := range *refs {
		branch, ok := r.(*ssa.If)
		if !ok {
			continue
		}
		if !decided {
			f.ends[branch] = true
			continue
		}
		block := branch.Block()
		to := block.Succs[1]
		if noneWhenTrue {
			to = block.Succs[0]
		}
		f.empty[[2]*ssa.BasicBlock{block, to}] = true
	}
}

// flip returns the comparison that holds with its operands swapped.
func flip(op token.Token) token.Token {
	switch op {
	case token.LSS:
		return token.GTR
	case token.GTR:
		return token.LSS
	case token.LEQ:
		return token.GEQ
	case token.GEQ:
		return token.LEQ
	}
	return op
}

// dropped returns whether a path from the call reaches a return, whose position it returns, or the call again, with
// no instruction that ends the function's hold on the claims.
func (f *claimFlow) dropped(call *ssa.Call) (bool, token.Pos) {
	start := call.Block()
	index := -1
	for i, instr := range start.Instrs {
		if instr == call {
			index = i
		}
		if index >= 0 && f.ends[instr] {
			return false, token.NoPos
		}
	}
	endsBefore := false
	for _, instr := range start.Instrs[:index] {
		endsBefore = endsBefore || f.ends[instr]
	}
	visited := map[*ssa.BasicBlock]bool{}
	var walk func(from *ssa.BasicBlock) (bool, token.Pos)
	exit := func(b *ssa.BasicBlock) (bool, token.Pos) {
		switch last := b.Instrs[len(b.Instrs)-1].(type) {
		case *ssa.Return:
			return true, returnPos(last)
		case *ssa.Panic:
			return false, token.NoPos
		}
		return walk(b)
	}
	walk = func(from *ssa.BasicBlock) (bool, token.Pos) {
		for _, to := range from.Succs {
			if f.empty[[2]*ssa.BasicBlock{from, to}] || visited[to] {
				continue
			}
			visited[to] = true
			if to == start {
				if !endsBefore {
					return true, token.NoPos
				}
				continue
			}
			if f.endsIn(to) {
				continue
			}
			if dropped, at := exit(to); dropped {
				return true, at
			}
		}
		return false, token.NoPos
	}
	if last, ok := start.Instrs[len(start.Instrs)-1].(*ssa.Return); ok {
		return true, returnPos(last)
	}
	return walk(start)
}

// returnPos returns the position of a return statement, or returnsImplicitly for the end of a function.
func returnPos(r *ssa.Return) token.Pos {
	if r.Pos().IsValid() {
		return r.Pos()
	}
	return returnsImplicitly
}

// endsIn returns whether an instruction of b ends the function's hold on the claims.
func (f *claimFlow) endsIn(b *ssa.BasicBlock) bool {
	for _, instr := range b.Instrs {
		if f.ends[instr] {
			return true
		}
	}
	return false
}

// exportReserveCounts exports the reserveCount fact of each function of the package whose parameters are, or compute,
// the n of a state.Earmark.Reserve or of a function with the fact.
func exportReserveCounts(pass *analysis.Pass, ssaInfo *buildssa.SSA) {
	for changed := true; changed; {
		changed = false
		for _, fn := range ssaInfo.SrcFuncs {
			obj, ok := fn.Object().(*types.Func)
			if !ok || fn.Blocks == nil || isTest(pass, fn.Pos()) || pass.ImportObjectFact(obj, new(reserveCount)) {
				continue
			}
			params := map[int]bool{}
			for _, b := range fn.Blocks {
				for _, instr := range b.Instrs {
					call, ok := instr.(*ssa.Call)
					if !ok {
						continue
					}
					for _, arg := range reserveCountArgs(pass, call) {
						for _, p := range paramsOf(arg, map[ssa.Value]bool{}) {
							params[paramIndex(fn, p)] = true
						}
					}
				}
			}
			delete(params, -1)
			if len(params) > 0 {
				pass.ExportObjectFact(obj, &reserveCount{Params: sortedInts(params)})
				changed = true
			}
		}
	}
}

func sortedInts(m map[int]bool) []int {
	var out []int
	for i := range m {
		out = append(out, i)
	}
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// paramIndex returns the index of p in fn's signature, or -1 for its receiver or a parameter of another function.
func paramIndex(fn *ssa.Function, p *ssa.Parameter) int {
	offset := 0
	if fn.Signature.Recv() != nil {
		offset = 1
	}
	for i, q := range fn.Params {
		if q == p {
			return i - offset
		}
	}
	return -1
}

// reserveCountArgs returns the arguments of call that are the n of a state.Earmark.Reserve, or of a function with the
// reserveCount fact.
func reserveCountArgs(pass *analysis.Pass, call *ssa.Call) []ssa.Value {
	callee := call.Call.StaticCallee()
	if callee == nil {
		return nil
	}
	obj, ok := callee.Object().(*types.Func)
	if !ok {
		if callee.Origin() != nil {
			obj, ok = callee.Origin().Object().(*types.Func)
		}
		if !ok {
			return nil
		}
	}
	offset := 0
	if callee.Signature.Recv() != nil {
		offset = 1
	}
	var indexes []int
	if obj.Name() == "Reserve" && obj.Pkg() != nil && obj.Pkg().Path() == statePkg && callee.Signature.Recv() != nil && named(callee.Signature.Recv().Type(), statePkg, "Earmark") {
		indexes = []int{1}
	} else {
		var fact reserveCount
		if obj.Pkg() == nil || !pass.ImportObjectFact(obj.Origin(), &fact) {
			return nil
		}
		indexes = fact.Params
	}
	var args []ssa.Value
	for _, i := range indexes {
		if i+offset < len(call.Call.Args) {
			args = append(args, call.Call.Args[i+offset])
		}
	}
	return args
}

// paramsOf returns the parameters v is computed from.
func paramsOf(v ssa.Value, seen map[ssa.Value]bool) []*ssa.Parameter {
	var out []*ssa.Parameter
	walkSources(v, seen, func(src ssa.Value) bool {
		if p, ok := src.(*ssa.Parameter); ok {
			out = append(out, p)
		}
		return false
	})
	return out
}

// walkSources calls visit with v and each value v is computed from, through arithmetic, conversions, phis, loads,
// fields, elements and the arguments of calls, until visit returns true, and returns whether it did.
func walkSources(v ssa.Value, seen map[ssa.Value]bool, visit func(ssa.Value) bool) bool {
	if v == nil || seen[v] || len(seen) > 512 {
		return false
	}
	seen[v] = true
	if visit(v) {
		return true
	}
	var next []ssa.Value
	switch v := v.(type) {
	case *ssa.BinOp:
		next = []ssa.Value{v.X, v.Y}
	case *ssa.UnOp:
		next = []ssa.Value{v.X}
	case *ssa.Convert:
		next = []ssa.Value{v.X}
	case *ssa.ChangeType:
		next = []ssa.Value{v.X}
	case *ssa.MultiConvert:
		next = []ssa.Value{v.X}
	case *ssa.Extract:
		next = []ssa.Value{v.Tuple}
	case *ssa.Field:
		next = []ssa.Value{v.X}
	case *ssa.FieldAddr:
		next = []ssa.Value{v.X}
	case *ssa.Index:
		next = []ssa.Value{v.X}
	case *ssa.IndexAddr:
		next = []ssa.Value{v.X}
	case *ssa.Lookup:
		next = []ssa.Value{v.X}
	case *ssa.Slice:
		next = []ssa.Value{v.X}
	case *ssa.Phi:
		next = v.Edges
	case *ssa.Call:
		next = append([]ssa.Value{v.Call.Value}, v.Call.Args...)
		if _, ok := v.Call.Value.(*ssa.Function); ok {
			next = v.Call.Args
		}
	case *ssa.Parameter:
		// An element a range over a func yields, such as a store List's, comes from the func.
		if seq := rangedSeq(v); seq != nil {
			next = []ssa.Value{seq}
		}
	case *ssa.Alloc:
		// A local's value is what's stored in it, or in its fields and elements, such as a slice literal's.
		for _, r := range *v.Referrers() {
			switch r := r.(type) {
			case *ssa.Store:
				next = append(next, r.Val)
			case *ssa.IndexAddr, *ssa.FieldAddr:
				for _, rr := range *r.(ssa.Value).Referrers() {
					if s, ok := rr.(*ssa.Store); ok {
						next = append(next, s.Val)
					}
				}
			}
		}
	}
	for _, n := range next {
		if walkSources(n, seen, visit) {
			return true
		}
	}
	return false
}

// rangedSeq returns the func a range-over-func ranges over, if p is a parameter of its yield function: the range's
// element.
func rangedSeq(p *ssa.Parameter) ssa.Value {
	yield := p.Parent()
	if _, ok := yield.Syntax().(*ast.RangeStmt); !ok || yield.Parent() == nil {
		return nil
	}
	for _, b := range yield.Parent().Blocks {
		for _, instr := range b.Instrs {
			call, ok := instr.(*ssa.Call)
			if !ok {
				continue
			}
			for _, arg := range call.Call.Args {
				if arg == yield {
					return call.Call.Value
				}
				if c, ok := arg.(*ssa.MakeClosure); ok && c.Fn == yield {
					return call.Call.Value
				}
			}
		}
	}
	return nil
}

// checkReserveCount reports a Reserve whose n, the most claims its caller wants, is computed from a store read: a Get
// or a List of a store's Reader or Index, or of a pkg/cluster type, in the same function. A count computed from a read
// outside Reserve, such as a shortfall, is stale by the time Reserve admits under the store's lock.
func checkReserveCount(pass *analysis.Pass, call *ssa.Call) {
	for _, arg := range reserveCountArgs(pass, call) {
		var read *ssa.Call
		walkSources(arg, map[ssa.Value]bool{}, func(v ssa.Value) bool {
			if c, ok := v.(*ssa.Call); ok && storeRead(c) {
				read = c
				return true
			}
			return false
		})
		if read != nil {
			pass.Reportf(call.Pos(), "the n of %s is computed from a store read (the %s at line %d): pass the most the caller wants, and let admit check what the store holds under its lock",
				calleeName(call), calleeName(read), pass.Fset.Position(read.Pos()).Line)
			return
		}
	}
}

// storeRead returns whether call is a Get or a List of a pkg/state Reader, Store or Index, or of a pkg/cluster type.
func storeRead(call *ssa.Call) bool {
	callee := call.Call.StaticCallee()
	if callee == nil || (callee.Name() != "Get" && callee.Name() != "List") || callee.Signature.Recv() == nil {
		return false
	}
	recv := callee.Signature.Recv().Type()
	if p, ok := recv.(*types.Pointer); ok {
		recv = p.Elem()
	}
	n, ok := types.Unalias(recv).(*types.Named)
	return ok && n.Obj().Pkg() != nil && holdsState(n.Obj().Pkg().Path())
}

// calleeName returns the name of the function or method call calls, without type arguments.
func calleeName(call *ssa.Call) string {
	callee := call.Call.StaticCallee()
	switch {
	case callee == nil && call.Call.IsInvoke():
		return call.Call.Method.Name()
	case callee == nil:
		return call.Call.Value.Name()
	case callee.Origin() != nil:
		callee = callee.Origin()
	}
	if obj := callee.Object(); obj != nil {
		return obj.Name()
	}
	return callee.Name()
}
