// Package events is a stand-in for pkg/events: an event, and the recorder that publishes it to the API server.
package events

import "sigs.k8s.io/controller-runtime/pkg/client"

// Event is an event about InvolvedObject.
type Event struct {
	InvolvedObject client.Object
}

// Recorder publishes events.
type Recorder interface {
	Publish(...Event)
}
