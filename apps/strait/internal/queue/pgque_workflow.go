package queue

import (
	"context"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// WorkflowRunReady is a workflow run that a transaction created queued.
type WorkflowRunReady struct {
	RunID     string
	ProjectID string
	Priority  int
	Mode      domain.ExecutionMode
}

// AnnounceWorkflowRunInTx sends the ready event of a workflow run in the transaction that created
// it, so the run and its event commit together. The event goes to the route of the HTTP jobs: a
// workflow run takes the same claim, lease, priority and turns of the projects as a job run.
//
// A run of a workflow served by workers gets no event and stays queued, and the reconciler leaves
// it so too: the worker stream does not carry a workflow call yet, and a worker that claimed one
// would run it as a job. It reports sent false then.
func (q *PgQueQueue) AnnounceWorkflowRunInTx(ctx context.Context, tx store.DBTX, run WorkflowRunReady) (sent bool, err error) {
	if run.Mode == domain.ExecutionModeWorker {
		return false, nil
	}
	ready := &domain.JobRun{
		Kind: domain.RunKindWorkflow, ID: run.RunID, ProjectID: run.ProjectID, Status: domain.RunStateQueued,
		Priority: run.Priority, ExecutionMode: domain.ExecutionModeHTTP,
	}
	if err := q.AnnounceQueuedInTx(ctx, tx, []*domain.JobRun{ready}); err != nil {
		return false, fmt.Errorf("announce workflow run: %w", err)
	}
	return true, nil
}
