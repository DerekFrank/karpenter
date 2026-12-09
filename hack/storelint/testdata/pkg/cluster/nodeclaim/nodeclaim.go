// Package nodeclaim is a stand-in for a kind's subpackage of pkg/cluster: its Derived fields, two of them held, and the
// aliases and Fields state-gen writes to zz_generated.state.go. A *corev1.Node stands in for a NodeClaim.
package nodeclaim

import corev1 "k8s.io/api/core/v1"

// Derived are the NodeClaim store's Derived fields.
//
// +state:derived:store=NodeClaim,key=string,object=*corev1.Node
type Derived struct {
	Linked LinkedNode
	// +state:holds,source=types.NamespacedName
	Nominations Nominations
	// +state:holds
	Usage Usage
}

// LinkedNode is the Node a NodeClaim links.
type LinkedNode struct{ Node *corev1.Node }

// Nominations is a contribution into itself.
type Nominations int

func (n Nominations) Update(f Nominations, prev Nominations) Nominations { return f + n - prev }
func (n Nominations) Equal(o Nominations) bool                           { return n == o }
func (n Nominations) Covers(Nominations) bool                            { return n != 0 }

// Usage is a contribution into itself.
type Usage int

func (u Usage) Update(f Usage, prev Usage) Usage { return f + u - prev }
func (u Usage) Equal(o Usage) bool               { return u == o }
func (u Usage) Covers(Usage) bool                { return u != 0 }
