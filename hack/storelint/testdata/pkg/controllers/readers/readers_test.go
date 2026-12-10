package readers

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// A test may hold a client that reads, ask a manager for one, and watch through the informers: the rules cover
// non-test files only.
type fixture struct {
	reads client.Client
}

func register(m manager.Manager, c *Controller) error {
	_ = fixture{reads: m.GetClient()}
	return controllerruntime.NewControllerManagedBy(m).For(&corev1.Pod{}).Complete(c)
}

var _ = context.Background
