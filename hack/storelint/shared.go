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

	"github.com/awslabs/operatorpkg/state/lint"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

// Shared names the objects pkg/cluster's values share with a store, which statelint's clientwrite, statusconditions
// and heldwrite follow besides those a read that doesn't copy returns: outside pkg/cluster, whose own values they are,
// a field of a value of a type pkg/cluster declares, such as a NodeClaim entry's Derived.Linked.Node; a NodeView's
// NodeClaim() or Node(); and what a pkg/cluster function or method returns, its entries, such as NodePools.LaunchedNodes',
// or the objects a range over it yields, such as NodePools.UnlaunchedNodeClaims'. A Set* method of a pkg/cluster type
// writes its own value, not a store's object.
var Shared = lint.Shared{
	Object: func(pass *analysis.Pass, e ast.Expr) bool {
		switch e := e.(type) {
		case *ast.SelectorExpr:
			s, ok := fieldOf(pass, e)
			return ok && !inCluster(pass.Pkg.Path()) && inCluster(s.Obj().Pkg().Path())
		case *ast.CallExpr:
			fn, ok := typeutil.Callee(pass.TypesInfo, e).(*types.Func)
			if !ok || (fn.Name() != "NodeClaim" && fn.Name() != "Node") || fn.Type().(*types.Signature).Recv() == nil {
				return false
			}
			n, ok := namedOf(fn.Type().(*types.Signature).Recv().Type())
			return ok && inCluster(n.Obj().Pkg().Path()) && n.Obj().Name() == "NodeView"
		}
		return false
	},
	Returns: func(pass *analysis.Pass, call *ast.CallExpr) bool {
		fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
		return ok && fn.Pkg() != nil && inCluster(fn.Pkg().Path())
	},
	Exempt: func(_ *analysis.Pass, fn *types.Func) bool { return fn.Pkg() != nil && inCluster(fn.Pkg().Path()) },
}

// Statelint are operatorpkg's statelint rules, an analyzer each, following what Shared names too, which cmd runs.
var Statelint = lint.AnalyzersWith(Shared)
