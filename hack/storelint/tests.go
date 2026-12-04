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
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/ast/inspector"
	"golang.org/x/tools/go/types/typeutil"
)

// checkTestClusterState reports, in the tests of a package outside pkg/state and pkg/cluster, a cluster.New without a
// cluster.WithSources among its options, which builds cluster state over the overlay client it's given rather than the
// env's Sources, which the env's client observes. A suite builds its state with expectations.NewClusterState, which
// passes env.Sources; a test that builds its own, over statetest.Objects, passes WithSources. A spread of options it
// can't see into, New(opts...), isn't reported.
func checkTestClusterState(pass *analysis.Pass, in *inspector.Inspector) {
	if path := pass.Pkg.Path(); holdsState(path) || strings.HasPrefix(path, statePkg+"/") {
		return
	}
	in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if !isTest(pass, call.Pos()) || !isClusterFunc(pass, call, "New") {
			return
		}
		sources := false
		for _, arg := range call.Args {
			ast.Inspect(arg, func(n ast.Node) bool {
				if c, ok := n.(*ast.CallExpr); ok && isClusterFunc(pass, c, "WithSources") {
					sources = true
				}
				return !sources
			})
		}
		if sources {
			return
		}
		if call.Ellipsis.IsValid() {
			if _, ok := ast.Unparen(call.Args[len(call.Args)-1]).(*ast.CallExpr); !ok {
				return
			}
		}
		pass.Reportf(call.Pos(), "cluster.New in a test without WithSources builds cluster state over the overlay client: build it with expectations.NewClusterState, over env.Sources, or pass cluster.WithSources")
	})
}

// isClusterFunc returns whether call calls the pkg/cluster function name.
func isClusterFunc(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	fn, ok := typeutil.Callee(pass.TypesInfo, call).(*types.Func)
	return ok && fn.Name() == name && fn.Pkg() != nil && fn.Pkg().Path() == clusterPkg && fn.Type().(*types.Signature).Recv() == nil
}
