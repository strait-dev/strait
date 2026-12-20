package workflows

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/store"
)

// ReplayStore is what a replay of a dead letter writes.
type ReplayStore interface {
	ReplayWorkflowDeadLetterFor(ctx context.Context, scope store.TenantScope, runID string, by store.WorkflowReplayRequest,
		admit store.WorkflowRunAdmit, create store.WorkflowRunCreator) (store.WorkflowReplay, error)
}

var _ ReplayStore = (*store.Queries)(nil)

// Replays makes the runs that replay dead letters of workflow runs (P5-D9): a new run from the start, with the
// same input, on the current version of the workflow, linked to the old run, which never changes. A repeat of a
// request gets the run the first one made (specs/workflowversion, rule 8).
type Replays struct {
	db     ReplayStore
	create store.WorkflowRunCreator
}

// errNoRunCreator is a server that has no trigger for workflow runs.
var errNoRunCreator = errors.New("workflow replays need the trigger of workflow runs")

// NewReplays returns the replays over db. create is the trigger of workflow runs, in the transaction of a replay.
func NewReplays(db ReplayStore, create store.WorkflowRunCreator) (*Replays, error) {
	if db == nil || create == nil {
		return nil, errNoRunCreator
	}
	return &Replays{db: db, create: create}, nil
}

// Replay replays the dead letter runID of the scope. admit, when set, holds the limits of the project for the new
// run, as for a trigger.
func (r *Replays) Replay(ctx context.Context, scope store.TenantScope, runID string, admit store.WorkflowRunAdmit) (store.WorkflowReplay, error) {
	return r.ReplayFor(ctx, scope, runID, store.WorkflowReplayRequest{}, admit)
}

// ReplayFor is Replay for a request that names its caller: the new run keeps who asked for it and the metadata of the
// request.
func (r *Replays) ReplayFor(
	ctx context.Context, scope store.TenantScope, runID string, by store.WorkflowReplayRequest, admit store.WorkflowRunAdmit,
) (store.WorkflowReplay, error) {
	replay, err := r.db.ReplayWorkflowDeadLetterFor(ctx, scope, runID, by, admit, r.create)
	if err != nil {
		return store.WorkflowReplay{}, fmt.Errorf("replay workflow run: %w", err)
	}
	return replay, nil
}
