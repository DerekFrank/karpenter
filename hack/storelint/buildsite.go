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

// builders are the state package's functions that build a store, a Deriver, an Issuer, a Notetaker or an index
// descriptor. An Issuer or a Notetaker works only once a store's builder attaches it, so pkg/cluster builds each with
// its store and hands it to its writer.
var builders = map[string]bool{
	"NewObjectStore": true, "NewSourceStore": true, "NewStore": true, "DeriverOf": true, "SelfDeriverOf": true,
	"IssuerOf": true, "NotetakerOf": true, "IndexOn": true, "LabelIndexOn": true,
}

// checkBuildSites reports a state builder called outside pkg/cluster and tests: a controller passes its policy to a
// pkg/cluster builder from its Register, which statelint's gate checks.
func checkBuildSites(c *checker) {
	if inCluster(c.pass.Pkg.Path()) || inState(c.pass.Pkg.Path()) {
		return
	}
	c.in.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isTest(c.pass, call.Pos()) {
			return
		}
		fn, ok := typeutil.Callee(c.pass.TypesInfo, call).(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Pkg().Path() != statePkg || !builders[fn.Name()] || fn.Type().(*types.Signature).Recv() != nil {
			return
		}
		c.reportf(call.Pos(), "state.%s builds a store: build it in pkg/cluster, behind a builder a controller's Register(context.Context, manager.Manager) error calls with its policy", fn.Name())
	})
}
