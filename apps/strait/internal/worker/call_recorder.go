package worker

import (
	"context"

	"strait/internal/groupcommit"
	"strait/internal/store"
)

var callRecordScope = store.NewSystemScope("worker-dispatch")

// callStore records calls; store.Queries is the implementation.
type callStore interface {
	RecordCallSent(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) (bool, error)
	RecordCallsSent(ctx context.Context, system store.SystemScope, calls []store.SentCall) ([]bool, error)
}

// callRecorder writes the records made right before a call. A claim starts several runs together, so
// most of them share their statement with others (groupcommit.Group). The statement never waits for a
// lock (store.RecordCallsSent), so one locked run cannot hold back the others.
type callRecorder struct {
	store callStore
	group *groupcommit.Group[store.SentCall, bool]
}

func newCallRecorder(s callStore) *callRecorder {
	return &callRecorder{store: s, group: groupcommit.New(func(ctx context.Context, calls []store.SentCall) ([]bool, error) {
		return s.RecordCallsSent(ctx, callRecordScope, calls)
	})}
}

// record records that call is about to go out, and reports false when no open attempt of the run
// took the record. A caller whose context ends before it joins a batch records nothing.
func (c *callRecorder) record(ctx context.Context, call store.SentCall) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if recorded, err := c.group.Add(ctx, call); err == nil {
		return recorded, nil
	}
	// The batch failed as a whole, most often because another transaction holds one of its
	// attempts. Each call is then recorded on its own, and only the one that is locked waits.
	return c.store.RecordCallSent(ctx, call.Scope, call.RunID, call.Claim, call.Via)
}
