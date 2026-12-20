package rest

import (
	"context"

	"strait/internal/store"
)

// auditTestRecordHead is the head of a chain long enough to hold any entry a
// mocked export streams.
func auditTestRecordHead(context.Context, store.ProjectScope) (store.RecordHead, error) {
	return store.RecordHead{Seq: 1 << 30}, nil
}
