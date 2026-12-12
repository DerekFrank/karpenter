// Package nodeclaim is a stand-in for a kind's subpackage of pkg/cluster: its Derived fields, two of them held, and the
// aliases and Fields state-gen writes to zz_generated.state.go. A *corev1.Node stands in for a NodeClaim.
package nodeclaim

import corev1 "k8s.io/api/core/v1"

// Derived are the NodeClaim store's Derived fields.
//
// +state:derived:store=NodeClaim,key=string,object=*corev1.Node
type Derived struct {
	Linked LinkedNode
	// +state:notes,source=types.NamespacedName
	Nominations Nominations
	// +state:permits
	Usage Usage
}

// LinkedNode is the Node a NodeClaim links.
type LinkedNode struct{ Node *corev1.Node }

// Nominations is a contribution into itself, whose Update state-gen writes.
//
// +state:contribution
type Nominations int // want Nominations:"equal"

// Usage is a contribution into itself, whose Update state-gen writes.
//
// +state:contribution
type Usage int // want Usage:"equal"
