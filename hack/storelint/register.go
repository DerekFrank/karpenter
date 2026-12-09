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

// checkRegister reports, outside pkg/cluster and tests, a call of a controller's Register(context.Context,
// manager.Manager) error, of a type pkg/controllers declares or of operatorpkg's controller.Controller, and any call of
// an Operator's WithControllers: a controller is registered only through cluster state's one entry point,
// cluster.State.RegisterControllers, which starts the shared state before the controllers that read it.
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
		if !ok || fn.Pkg() == nil {
			return
		}
		sig := fn.Type().(*types.Signature)
		if sig.Recv() == nil {
			return
		}
		switch fn.Name() {
		case "WithControllers":
			if n, ok := namedOf(sig.Recv().Type()); ok && n.Obj().Name() == "Operator" {
				c.reportf(call.Pos(), "%s registers controllers: register them through cluster.State.RegisterControllers", types.ExprString(call.Fun))
			}
		case "Register":
			if registerSignature(sig) && controllerType(sig.Recv().Type()) {
				c.reportf(call.Pos(), "%s registers a controller: register it through cluster.State.RegisterControllers", types.ExprString(call.Fun))
			}
		}
	})
}

// controllerType returns whether t, a Register method's receiver, is a type pkg/controllers declares or operatorpkg's
// controller.Controller.
func controllerType(t types.Type) bool {
	n, ok := namedOf(t)
	if !ok {
		return false
	}
	path := n.Obj().Pkg().Path()
	return inControllers(path) || (path == controllerPkg && n.Obj().Name() == "Controller")
}
