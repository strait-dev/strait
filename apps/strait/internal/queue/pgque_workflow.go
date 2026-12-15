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
// it, so the run and its event commit together. A workflow run takes the same claim, lease, priority,
// turns of the projects and limits of its definition as a job run. A run served over HTTP goes to the
// route of the HTTP jobs; one served by workers goes to the route of its project, queue and
// environment, which the engines that hold workers of that queue claim from. The worker the call then
// goes to serves the workflow in the code version of the run. It reports whether it sent the event.
func (q *PgQueQueue) AnnounceWorkflowRunInTx(ctx context.Context, tx store.DBTX, run WorkflowRunReady) (sent bool, err error) {
	ready := &domain.JobRun{
		Kind: domain.RunKindWorkflow, ID: run.RunID, ProjectID: run.ProjectID, Status: domain.RunStateQueued,
		Priority: run.Priority, ExecutionMode: domain.ExecutionModeHTTP,
	}
	if run.Mode == domain.ExecutionModeWorker {
		ready.ExecutionMode = domain.ExecutionModeWorker
		// The route of a worker-mode run is that of its definition and queue, which the run row holds.
		if err := tx.QueryRow(ctx, `SELECT definition_id::text, queue_name FROM runs WHERE id = $1::uuid AND kind = 'workflow'`,
			run.RunID).Scan(&ready.JobID, &ready.QueueName); err != nil {
			return false, fmt.Errorf("announce workflow run: read its route: %w", err)
		}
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

// WorkflowQueued returns q as the store sends the ready events of the workflow runs a transaction of its own queues,
// such as a resume or a release of held runs. The events are sent under DeferRouteSetup, as a pipeline transition
// sends those of its job runs: a route this process has not set up rolls the transaction back, PrepareRoutes sets it
// up with no transaction held, and the transaction runs again.
func (q *PgQueQueue) WorkflowQueued() store.WorkflowQueuedAnnouncer {
	return workflowQueued{q: q}
}

type workflowQueued struct{ q *PgQueQueue }

var _ store.WorkflowQueuedAnnouncer = workflowQueued{}

func (w workflowQueued) AnnounceQueuedInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	return w.q.AnnounceQueuedInTx(DeferRouteSetup(ctx), tx, runs)
}

func (w workflowQueued) PrepareRoutes(ctx context.Context, routeKeys []string) error {
	return w.q.PrepareRoutes(ctx, routeKeys)
}
