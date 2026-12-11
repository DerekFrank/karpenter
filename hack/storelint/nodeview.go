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
)

// checkNodeEntryFields reports, outside pkg/cluster, a read of a node fact NodeView owns straight from a node entry:
// any field of the Node a NodeClaim entry's Derived.Linked.Node holds, and the Labels, Spec.Taints, Status.Capacity or
// Status.Allocatable of a NodeClaim entry's or a node entry's Object. Which object each fact comes from depends on the
// node's registration and initialization, so a reader reads it through nodeclaim.ViewOfNodeClaim or nodeclaim.ViewOfNode.
// A NodeClaim's own spec and status, such as its NodeClassRef or conditions, are read from the entry's Object.
func checkNodeEntryFields(c *checker) {
	pass := c.pass
	if inCluster(pass.Pkg.Path()) || inState(pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.SelectorExpr)(nil)}, func(n ast.Node) {
		sel := n.(*ast.SelectorExpr)
		if isTest(pass, sel.Pos()) {
			return
		}
		if inner, ok := fieldOf(pass, sel.X); ok && inCluster(inner.Obj().Pkg().Path()) && inner.Obj().Name() == "Node" && linkedNode(inner.Recv()) {
			c.reportf(sel.Pos(), "%s reads the Node a NodeClaim entry carries: read it through nodeclaim.ViewOfNodeClaim", types.ExprString(sel))
			return
		}
		var object ast.Expr
		switch sel.Sel.Name {
		case "Labels":
			object = sel.X
		case "Taints", "Capacity", "Allocatable":
			parent, ok := ast.Unparen(sel.X).(*ast.SelectorExpr)
			if !ok || (sel.Sel.Name == "Taints") != (parent.Sel.Name == "Spec") || (sel.Sel.Name != "Taints") != (parent.Sel.Name == "Status") {
				return
			}
			object = parent.X
		default:
			return
		}
		if s, ok := fieldOf(pass, object); ok && s.Obj().Pkg().Path() == statePkg && s.Obj().Name() == "Object" && nodeEntry(s.Recv()) {
			c.reportf(sel.Pos(), "%s reads a node fact from a node entry's object: read it through the node's cluster.NodeView", types.ExprString(sel))
		}
	})
}

// linkedNode returns whether t is the LinkedNode, of pkg/cluster or a subpackage, a NodeClaim's Derived links its Node
// through.
func linkedNode(t types.Type) bool {
	n, ok := namedOf(t)
	return ok && inCluster(n.Obj().Pkg().Path()) && n.Obj().Name() == "LinkedNode"
}

// fieldOf returns the field selection e is, if it's one.
func fieldOf(pass *analysis.Pass, e ast.Expr) (*types.Selection, bool) {
	sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
	if !ok {
		return nil, false
	}
	s, ok := pass.TypesInfo.Selections[sel]
	return s, ok && s.Kind() == types.FieldVal && s.Obj().Pkg() != nil
}

// nodeEntry returns whether t is a NodeClaim's or a Node's entry: a state.Entry whose Derived is nodeclaim.Derived or
// node.Derived.
func nodeEntry(t types.Type) bool {
	n, ok := types.Unalias(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil || n.Obj().Pkg().Path() != statePkg || n.Obj().Name() != "Entry" || n.TypeArgs().Len() != 2 {
		return false
	}
	d := n.TypeArgs().At(1)
	return named(d, nodeClaimPkg, "Derived") || named(d, nodePkg, "Derived")
}
