package store

import (
	"context"
	"fmt"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// StepReopen is one step run to take back to pending, with the dependencies it has counted once
// its dependencies that stay as they are are taken into account.
type StepReopen struct {
	StepRunID     string
	DepsCompleted int
}

// ReopenStepRuns takes the step runs of a workflow run of the project back to a state the engine
// starts again: no output, error or times, no job run, and uncounted. A step whose dependencies
// are all counted is pending and any other waits, as the run created them. Each uncount names a
// dependent that has not started and counted a reopened step, with how many reopened steps it
// counted: those counts are taken back, so the step is counted again when it ends.
//
// It reports how many step runs it reopened. A running step run is never touched. The caller
// holds the run's lock and has decided which steps may be reopened.
func (q *Queries) ReopenStepRuns(ctx context.Context, scope ProjectScope, workflowRunID string, reopen []StepReopen, uncount map[string]int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReopenStepRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("reopen step runs: %w", err)
	}

	ids := make([]string, len(reopen))
	counted := make([]int32, len(reopen))
	for i := range reopen {
		ids[i], counted[i] = reopen[i].StepRunID, int32(reopen[i].DepsCompleted) //nolint:gosec // a dependency count is far below the int32 range
	}
	uncountIDs := make([]string, 0, len(uncount))
	uncountN := make([]int32, 0, len(uncount))
	for id, n := range uncount {
		uncountIDs = append(uncountIDs, id)
		uncountN = append(uncountN, int32(n)) //nolint:gosec // a dependency count is far below the int32 range
	}

	var reopened int64
	err = q.db.QueryRow(ctx, `
		WITH reopened AS (
			UPDATE workflow_step_runs s
			SET status = CASE WHEN r.counted >= s.deps_required THEN 'pending' ELSE 'waiting' END,
			    deps_completed = r.counted, job_run_id = NULL, output = NULL, error = NULL,
			    started_at = NULL, finished_at = NULL, advanced = false
			FROM unnest($2::uuid[], $3::int[]) AS r(id, counted)
			WHERE s.id = r.id AND s.workflow_run_id = $1 AND s.status <> 'running'
			  AND `+stepRunOfProject("s.", "$6")+`
			RETURNING s.id
		),
		uncounted AS (
			UPDATE workflow_step_runs s
			SET deps_completed = GREATEST(s.deps_completed - u.n, 0),
			    status = CASE WHEN GREATEST(s.deps_completed - u.n, 0) < s.deps_required THEN 'waiting' ELSE s.status END
			FROM unnest($4::uuid[], $5::int[]) AS u(id, n)
			WHERE s.id = u.id AND s.workflow_run_id = $1 AND s.status IN ('pending', 'waiting') AND s.started_at IS NULL
			  AND `+stepRunOfProject("s.", "$6")+`
			RETURNING s.id
		)
		SELECT count(*) FROM reopened`,
		workflowRunID, ids, counted, uncountIDs, uncountN, projectID).Scan(&reopened)
	if err != nil {
		return 0, fmt.Errorf("reopen step runs: %w", err)
	}
	return reopened, nil
}

// ListStepRunsWithCounts returns every step run of a workflow run of the project with Counted set from its
// advanced column: whether the step has been counted toward its dependents. The ordinary list
// does not read it, because only a reopen needs to know.
func (q *Queries) ListStepRunsWithCounts(ctx context.Context, scope ProjectScope, workflowRunID string) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsWithCounts")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list step runs with counts: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at,
		       advanced
		FROM workflow_step_runs
		WHERE workflow_run_id = $1 AND `+stepRunOfProject("", "$2")+`
		ORDER BY created_at, id`, workflowRunID, projectID)
	if err != nil {
		return nil, fmt.Errorf("list step runs with counts: %w", err)
	}
	stepRuns, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.WorkflowStepRun, error) {
		var sr domain.WorkflowStepRun
		var jobRunID, stepErr *string
		var output []byte
		var attempt int
		if err := row.Scan(&sr.ID, &sr.WorkflowRunID, &sr.WorkflowStepID, &sr.StepRef, &jobRunID, &sr.Status,
			&sr.DepsCompleted, &sr.DepsRequired, &output, &stepErr, &sr.StartedAt, &sr.FinishedAt, &attempt,
			&sr.CreatedAt, &sr.Counted); err != nil {
			return sr, err
		}
		if jobRunID != nil {
			sr.JobRunID = *jobRunID
		}
		if stepErr != nil {
			sr.Error = *stepErr
		}
		sr.Output = output
		sr.Attempt = attempt
		return sr, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list step runs with counts: %w", err)
	}
	return stepRuns, nil
}
