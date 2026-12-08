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
	"go/constant"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/buildssa"
	"golang.org/x/tools/go/ssa"
)

// checkClaims reports, outside pkg/state and tests, a Reserve* whose holds a path drops.
func checkClaims(pass *analysis.Pass) {
	ssaInfo := pass.ResultOf[buildssa.Analyzer].(*buildssa.SSA)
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

// holdsClaims returns whether t is a *state.Hold, a slice or array of them, or a struct with a field that holds them,
// such as cluster.Reservation, under any names.
func holdsClaims(t types.Type) bool {
	for range 4 {
		switch u := types.Unalias(t).Underlying().(type) {
		case *types.Pointer:
			return named(u, statePkg, "Hold")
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
		pass.Reportf(call.Pos(), "the holds %s returns are dropped %s: release them, return them, store them or pass them on, on every path", name, where)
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
