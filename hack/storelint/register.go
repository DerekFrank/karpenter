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

// checkRegister reports, outside pkg/cluster and tests, any call of an Operator's WithControllers, which registers
// controllers straight with the manager: a controller is registered only through cluster.State.RegisterControllers,
// which registers it through the state's gate. A controller's own Register called outside the gate is statelint's
// gateregister.
func checkRegister(c *checker) {
	if inCluster(c.pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(c.pass, call.Pos()) {
			return
		}
		fn, ok := typeutil.Callee(c.pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Name() != "WithControllers" {
			return
		}
		recv := fn.Type().(*types.Signature).Recv()
		if recv == nil {
			return
		}
		if n, ok := namedOf(recv.Type()); ok && n.Obj().Name() == "Operator" {
			c.reportf(call.Pos(), "%s registers controllers: register them through cluster.State.RegisterControllers", types.ExprString(call.Fun))
		}
	})
}
