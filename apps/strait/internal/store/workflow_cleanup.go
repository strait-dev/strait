package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The cleanup run of a code-first workflow run (specs/workflowcleanup). The move that ends a run with registered
// cleanups creates it, scheduled for the end of the lease of the last call (migration workflow_lifecycle). It runs the
// cleanups of its parent from the highest order down, each a step of its own journal.

// WorkflowCleanupTrigger is runs.triggered_by of a cleanup run.
const WorkflowCleanupTrigger = "cleanup"

// workflowCleanupDueSQL makes the cleanup run of a parent due now, when the call that held the parent's last claim
// reports its end: no customer code of the parent runs any more (specs/workflowcleanup, rule 4). The attempt of that
// claim is closed by the end of the parent, and keeps the claim number it had.
//
// run-kinds: workflow. The cleanup run is named by its parent, and the condition names the kind.
const workflowCleanupDueSQL = `
UPDATE runs c SET scheduled_at = now()
FROM workflow_cleanups l
WHERE l.parent_run_id = $1::uuid AND c.id = l.cleanup_run_id AND c.kind = 'workflow'
  AND c.state = 'scheduled' AND c.scheduled_at > now()
  AND EXISTS (
	SELECT 1 FROM run_attempts a
	WHERE a.run_id = $1::uuid AND a.attempt_number = $2 AND a.claim_generation = $3::bigint AND a.outcome IS NOT NULL)`

// ReleaseWorkflowCleanup makes the cleanup run of runID due now when the call of attempt and claim was the last
// one of the run. It is called in the transaction that ends that call, which holds the lock of the parent. A run
// with no cleanup run, or a call that was not the last, changes nothing.
func (q *Queries) ReleaseWorkflowCleanup(ctx context.Context, runID string, attempt int, claim int64) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReleaseWorkflowCleanup")
	defer span.End()

	if _, err := q.db.Exec(ctx, workflowCleanupDueSQL, runID, attempt, claim); err != nil {
		return fmt.Errorf("release workflow cleanup: %w", err)
	}
	return nil
}

// releaseCleanupAtCallEnd makes the cleanup run of a run that is now in state due, at the end of a call of it: the
// call reported its end, so none of its customer code runs any more. A run that is not final has none.
func (q *Queries) releaseCleanupAtCallEnd(ctx context.Context, end WorkflowCallEnd, state domain.RunStateName) error {
	if !state.IsFinal() {
		return nil
	}
	return q.ReleaseWorkflowCleanup(ctx, end.RunID, end.Attempt, end.Claim)
}

// WorkflowCleanupParent is the run whose cleanups a cleanup run carries out.
type WorkflowCleanupParent struct {
	RunID          string
	IdempotencyKey string
}

// workflowCleanupParentSQL reads the parent of a cleanup run of the project.
//
// run-kinds: workflow. The parent is named by its cleanup run, and the condition names the kind.
const workflowCleanupParentSQL = `
SELECT p.id::text, COALESCE(p.idempotency_key, '')
FROM workflow_cleanups l
JOIN runs p ON p.id = l.parent_run_id AND p.project_id = l.project_id AND p.kind = 'workflow'
WHERE l.cleanup_run_id = $1::uuid AND l.project_id = $2::uuid
  AND ($3::text = '' OR l.environment_id IS NOT DISTINCT FROM NULLIF($3::text, '')::uuid)`

// GetWorkflowCleanupParent returns the parent of the cleanup run runID of the scope, or ErrRunNotFound when runID is
// not a cleanup run there.
func (q *Queries) GetWorkflowCleanupParent(ctx context.Context, scope TenantScope, runID string) (WorkflowCleanupParent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowCleanupParent")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return WorkflowCleanupParent{}, fmt.Errorf("get workflow cleanup parent: %w", err)
	}
	var parent WorkflowCleanupParent
	err = q.boundTo(projectID).db.QueryRow(ctx, workflowCleanupParentSQL, runID, projectID, environmentID).
		Scan(&parent.RunID, &parent.IdempotencyKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowCleanupParent{}, ErrRunNotFound
	}
	if err != nil {
		return WorkflowCleanupParent{}, fmt.Errorf("get workflow cleanup parent: %w", err)
	}
	return parent, nil
}

// workflowCleanupOfSQL reads the cleanup run of a parent of the project.
//
// run-kinds: workflow. The cleanup run is named by its parent, and the condition names the kind.
const workflowCleanupOfSQL = `
SELECT c.id::text, c.state FROM workflow_cleanups l
JOIN runs c ON c.id = l.cleanup_run_id AND c.kind = 'workflow'
WHERE l.parent_run_id = $1::uuid AND l.project_id = $2::uuid`

// WorkflowCleanupRun is the cleanup run of a workflow run, as its parent shows it.
type WorkflowCleanupRun struct {
	RunID string
	State string
}

// GetWorkflowCleanupOf returns the cleanup run of the workflow run runID of the scope, or ErrRunNotFound when it has
// none.
func (q *Queries) GetWorkflowCleanupOf(ctx context.Context, scope TenantScope, runID string) (WorkflowCleanupRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowCleanupOf")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return WorkflowCleanupRun{}, fmt.Errorf("get workflow cleanup run: %w", err)
	}
	var run WorkflowCleanupRun
	err = q.boundTo(projectID).db.QueryRow(ctx, workflowCleanupOfSQL, runID, projectID).Scan(&run.RunID, &run.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowCleanupRun{}, ErrRunNotFound
	}
	if err != nil {
		return WorkflowCleanupRun{}, fmt.Errorf("get workflow cleanup run: %w", err)
	}
	return run, nil
}
