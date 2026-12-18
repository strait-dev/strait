package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrCostHoldNotFound means the scope has no open hold for the run.
var ErrCostHoldNotFound = errors.New("cost hold not found")

const costHoldColumns = `h.run_id::text, h.project_id::text, COALESCE(h.job_id::text, ''), COALESCE(h.workflow_id::text, ''),
	h.budget_ids::text[], h.reason, h.held_at,
	h.approved_budget_ids::text[], COALESCE(u.state, ''), COALESCE(u.ready_generation, 0), COALESCE(h.run_generation, 0)`

// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const costHoldFrom = ` FROM cost_holds h LEFT JOIN runs u ON u.id = h.run_id `

func scanCostHold(row pgx.Row) (domain.CostHold, error) {
	var h domain.CostHold
	err := row.Scan(&h.RunID, &h.ProjectID, &h.JobID, &h.WorkflowID, &h.BudgetIDs, &h.Reason, &h.HeldAt, &h.ApprovedBudgetIDs,
		&h.RunState, &h.RunGeneration, &h.HeldGeneration)
	return h, err
}

func (q *Queries) listCostHolds(ctx context.Context, tail string, args ...any) ([]domain.CostHold, error) {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `SELECT `+costHoldColumns+costHoldFrom+tail, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.CostHold
	for rows.Next() {
		h, err := scanCostHold(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// OpenCostHold records that budgets paused the run, in the transaction that paused it, so
// that the hold carries the claim generation of that pause. A run held again keeps the
// approvals it was given before.
func (q *Queries) OpenCostHold(ctx context.Context, scope ProjectScope, hold domain.CostHold) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenCostHold")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("open cost hold: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	_, err = q.db.Exec(ctx, `
		INSERT INTO cost_holds AS h (run_id, project_id, environment_id, job_id, workflow_id, budget_ids, reason, run_generation)
		VALUES ($2, $1, (SELECT u.environment_id FROM runs u WHERE u.id = $2 AND u.project_id = $1),
		        NULLIF($3, '')::uuid, NULLIF($6, '')::uuid, $4::text[]::uuid[], $5,
		        (SELECT u.ready_generation FROM runs u WHERE u.id = $2 AND u.project_id = $1))
		ON CONFLICT (run_id) DO UPDATE
		SET budget_ids = EXCLUDED.budget_ids, reason = EXCLUDED.reason, held_at = now(),
		    released_at = NULL, released_by = NULL, run_generation = EXCLUDED.run_generation
		WHERE h.project_id = EXCLUDED.project_id`,
		projectID, hold.RunID, hold.JobID, hold.BudgetIDs, hold.Reason, hold.WorkflowID)
	if err != nil {
		return fmt.Errorf("open cost hold: %w", err)
	}
	return nil
}

// LockPipelineOfRun reports whether the run executes a step of a pipeline run that is paused, and
// keeps that answer true until the transaction ends. Call it before any job run is locked.
func (q *Queries) LockPipelineOfRun(ctx context.Context, scope ProjectScope, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineOfRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("lock pipeline of run: %w", err)
	}
	var state domain.RunStateName
	err = q.db.QueryRow(ctx, `
		SELECT p.state FROM pipeline_step_runs s JOIN runs p ON p.id = s.pipeline_run_id
		WHERE s.job_run_id = $2 AND p.kind = 'pipeline' AND p.project_id = $1
		FOR SHARE OF p`, projectID, runID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock pipeline of run: %w", err)
	}
	return state == domain.RunStatePaused, nil
}

// CloseCostHold releases the run's open hold and adds the approved budgets. It reports
// false when there is no open hold, so a hold is released once.
func (q *Queries) CloseCostHold(ctx context.Context, scope ProjectScope, runID, releasedBy string, approved []string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CloseCostHold")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("close cost hold: %w", err)
	}
	if approved == nil {
		approved = []string{}
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE cost_holds h
		SET released_at = now(), released_by = $3,
		    approved_budget_ids = ARRAY(SELECT DISTINCT unnest(h.approved_budget_ids || $4::text[]::uuid[]))
		WHERE h.project_id = $1 AND h.run_id = $2 AND h.released_at IS NULL`,
		projectID, runID, releasedBy, approved)
	if err != nil {
		return false, fmt.Errorf("close cost hold: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// costHoldClosedByPause is who released the hold of a run that a person then paused.
const costHoldClosedByPause = "person_paused"

// closeCostHoldOfPause makes the pause of a run that a budget holds at generation the pause of a person, so
// that neither a budget with room nor an approval queues the run. It reports false when no budget holds the
// run. The caller has locked the run.
func (q *Queries) closeCostHoldOfPause(ctx context.Context, projectID, runID string, generation int64) (bool, error) {
	tag, err := q.db.Exec(ctx, `
		UPDATE cost_holds SET released_at = now(), released_by = $4
		WHERE project_id = $1 AND run_id = $2 AND released_at IS NULL
		  AND (COALESCE(run_generation, 0) = 0 OR run_generation = $3)`,
		projectID, runID, generation, costHoldClosedByPause)
	if err != nil {
		return false, fmt.Errorf("close cost hold of a paused run: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// KeepRunPaused makes the pause of a paused run of the scope the pause of a person, when a budget holds the run:
// from then on only a resume ends it. It reports false when no budget holds the run. A run that is not paused any
// more is ErrRunConflict.
func (q *Queries) KeepRunPaused(ctx context.Context, scope TenantScope, runID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.KeepRunPaused")
	defer span.End()

	bound, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("keep run paused: %w", err)
	}
	var kept bool
	err = bound.RunInTx(ctx, func(ctx context.Context, q *Queries) error {
		var state domain.RunStateName
		var generation int64
		// run-kinds: job, workflow, agent, external. The caller names the run.
		err := q.db.QueryRow(ctx, `
			SELECT state, ready_generation FROM runs
			WHERE project_id = $1 AND id = $2 AND ($3 = '' OR environment_id::text = $3) FOR UPDATE`,
			projectID, runID, environmentID).Scan(&state, &generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		if err != nil {
			return err
		}
		if state != domain.RunStatePaused {
			return fmt.Errorf("%w: run %s is %s, not paused", ErrRunConflict, runID, state)
		}
		kept, err = q.closeCostHoldOfPause(ctx, projectID, runID, generation)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("keep run paused: %w", err)
	}
	return kept, nil
}

// GetCostHold returns the run's open hold.
func (q *Queries) GetCostHold(ctx context.Context, scope ProjectScope, runID string) (domain.CostHold, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostHold")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.CostHold{}, fmt.Errorf("get cost hold: %w", err)
	}
	hold, err := scanCostHold(q.db.QueryRow(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`SELECT `+costHoldColumns+costHoldFrom+`WHERE h.project_id = $1 AND h.run_id = $2 AND h.released_at IS NULL`,
		projectID, runID))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CostHold{}, fmt.Errorf("get cost hold: %w", ErrCostHoldNotFound)
	}
	if err != nil {
		return domain.CostHold{}, fmt.Errorf("get cost hold: %w", err)
	}
	return hold, nil
}

// ListCostHolds returns the project's open holds, oldest first.
func (q *Queries) ListCostHolds(ctx context.Context, scope ProjectScope, limit int) ([]domain.CostHold, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCostHolds")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list cost holds: %w", err)
	}
	holds, err := q.listCostHolds(ctx,
		`WHERE h.project_id = $1 AND h.released_at IS NULL ORDER BY h.held_at, h.run_id LIMIT $2`, projectID, limit)
	if err != nil {
		return nil, fmt.Errorf("list cost holds: %w", err)
	}
	return holds, nil
}

// ListOpenCostHolds returns open holds of every project in run id order, after the run
// afterRunID, for the sweep that releases them.
func (q *Queries) ListOpenCostHolds(ctx context.Context, system SystemScope, afterRunID string, limit int) ([]domain.CostHold, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOpenCostHolds")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list open cost holds: %w", err)
	}
	holds, err := q.listCostHolds(ctx,
		`WHERE h.released_at IS NULL AND h.run_id > COALESCE(NULLIF($1, '')::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
		 ORDER BY h.run_id LIMIT $2`, afterRunID, limit)
	if err != nil {
		return nil, fmt.Errorf("list open cost holds: %w", err)
	}
	return holds, nil
}

// ApprovedCostBudgets returns the budgets a person let the run pass.
func (q *Queries) ApprovedCostBudgets(ctx context.Context, scope ProjectScope, runID string) ([]string, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("approved cost budgets: %w", err)
	}
	var approved []string
	err = q.db.QueryRow(ctx,
		`SELECT approved_budget_ids::text[] FROM cost_holds WHERE project_id = $1 AND run_id = $2`,
		projectID, runID).Scan(&approved)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("approved cost budgets: %w", err)
	}
	return approved, nil
}
