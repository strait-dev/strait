package approvals

import (
	"context"
	"errors"

	"strait/internal/store"
)

// Waker makes each run go on with its outcome, in the transaction q is bound to.
// See Tx.Wake.
type Waker func(ctx context.Context, q *store.Queries, outcomes []Outcome) error

// errNothingWakes keeps an answer from being stored while nothing could act on it.
var errNothingWakes = errors.New("nothing wakes the runs of approvals yet")

// PipelineRuns is the owner of the runs of pipelines.
type PipelineRuns struct {
	queries *store.Queries
	wake    Waker
}

var _ Runs = (*PipelineRuns)(nil)

// NewPipelineRuns returns an owner whose transactions come from queries. With no
// waker it refuses to end an approval that a run waits for, so the approval stays
// as it is and its timer is tried again.
func NewPipelineRuns(queries *store.Queries, wake Waker) *PipelineRuns {
	if wake == nil {
		wake = func(context.Context, *store.Queries, []Outcome) error { return errNothingWakes }
	}
	return &PipelineRuns{queries: queries, wake: wake}
}

// InTx implements Runs.
func (r *PipelineRuns) InTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	return r.queries.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		return fn(ctx, pipelineTx{queries: q, wake: r.wake})
	})
}

type pipelineTx struct {
	queries *store.Queries
	wake    Waker
}

// Queries implements Tx.
func (t pipelineTx) Queries() *store.Queries { return t.queries }

// LockRuns implements Tx. It takes the lock every transition of a pipeline run
// takes first.
func (t pipelineTx) LockRuns(ctx context.Context, runs []Run) ([]Run, error) {
	return t.queries.LockRunsOfApprovals(ctx, runs)
}

// Wake implements Tx.
func (t pipelineTx) Wake(ctx context.Context, outcomes []Outcome) error {
	return t.wake(ctx, t.queries, outcomes)
}
