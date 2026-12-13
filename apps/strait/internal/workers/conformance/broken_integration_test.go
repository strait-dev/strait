//go:build integration

package conformance

import (
	"context"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// brokenWorker is the reference client with every message it sends changed by edit.
func brokenWorker(edit func(*workerv1.WorkerMessage) *workerv1.WorkerMessage) Worker {
	return func(ctx context.Context, session Session) error {
		client := NewClient(session)
		client.edit = edit
		return client.Run(ctx)
	}
}

// without drops the messages that match.
func without(match func(*workerv1.WorkerMessage) bool) func(*workerv1.WorkerMessage) *workerv1.WorkerMessage {
	return func(msg *workerv1.WorkerMessage) *workerv1.WorkerMessage {
		if match(msg) {
			return nil
		}
		return msg
	}
}
