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

// WorkflowRunCreatedInTx counts a new workflow run once on the usage meter, as a job run is counted
// when it is enqueued, and then sends its ready event, both in the transaction that created it. A
// refusal of the meter rolls the run back. A workflow run counts once however many calls or steps it
// takes: only its creation passes here.
func (q *PgQueQueue) WorkflowRunCreatedInTx(ctx context.Context, tx store.DBTX, run WorkflowRunReady) error {
	created := &domain.JobRun{
		Kind: domain.RunKindWorkflow, ID: run.RunID, ProjectID: run.ProjectID, Status: domain.RunStateQueued,
		Priority: run.Priority, ExecutionMode: run.Mode, Attempt: 1,
	}
	if err := q.admitRuns(ctx, tx, []*domain.JobRun{created}); err != nil {
		return fmt.Errorf("count workflow run: %w", err)
	}
	if _, err := q.AnnounceWorkflowRunInTx(ctx, tx, run); err != nil {
		return err
	}
	return nil
}
