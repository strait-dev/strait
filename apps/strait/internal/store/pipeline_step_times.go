package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// stepTimeRuns is how many of the last runs of a pipeline tell how long its steps take.
const stepTimeRuns = 20

// ListTypicalStepTimes returns the median time each step of a pipeline took to complete
// in the last runs the scope can see, by step ref. A step that a retry took over did
// not run and is left out.
func (q *Queries) ListTypicalStepTimes(ctx context.Context, scope TenantScope, pipelineID string) (map[string]time.Duration, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListTypicalStepTimes")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list typical step times: %w", err)
	}
	args := sqlArgs{pipelineID, projectID, stepTimeRuns}
	rows, err := q.db.Query(ctx, `
		SELECT s.step_ref, percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM s.finished_at - s.started_at)::float8)
		FROM (
			SELECT id FROM runs
			WHERE definition_id = $1 AND project_id = $2 AND kind = 'pipeline'`+inEnvironment(&args, "environment_id", environmentID)+`
			ORDER BY created_at DESC LIMIT $3
		) recent
		JOIN pipeline_step_runs s ON s.pipeline_run_id = recent.id
		WHERE s.status = 'completed' AND s.finished_at > s.started_at
		GROUP BY s.step_ref`, args...)
	if err != nil {
		return nil, fmt.Errorf("list typical step times: %w", err)
	}
	times := make(map[string]time.Duration)
	var (
		ref     string
		seconds float64
	)
	if _, err := pgx.ForEachRow(rows, []any{&ref, &seconds}, func() error {
		times[ref] = time.Duration(seconds * float64(time.Second))
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list typical step times: %w", err)
	}
	return times, nil
}

// ListStepProgressScoped returns the ref, the status and the start of each step run of a
// pipeline run of the project, and nothing else about them.
func (q *Queries) ListStepProgressScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepProgressScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step progress: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT s.step_ref, s.status, s.started_at
		FROM runs r
		JOIN pipeline_step_runs s ON s.pipeline_run_id = r.id
		WHERE r.id = $1 AND r.project_id = $2 AND r.kind = 'pipeline'`, pipelineRunID, projectID)
	if err != nil {
		return nil, fmt.Errorf("list step progress: %w", err)
	}
	stepRuns, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.PipelineStepRun, error) {
		var sr domain.PipelineStepRun
		err := row.Scan(&sr.StepRef, &sr.Status, &sr.StartedAt)
		return sr, err
	})
	if err != nil {
		return nil, fmt.Errorf("list step progress: %w", err)
	}
	return stepRuns, nil
}

// ListRunCostsScoped returns the recorded compute cost of each run of the project that
// has one, by run id.
func (q *Queries) ListRunCostsScoped(ctx context.Context, scope ProjectScope, runIDs []string) (map[string]int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunCostsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list run costs: %w", err)
	}
	costs := make(map[string]int64)
	if len(runIDs) == 0 {
		return costs, nil
	}
	rows, err := q.db.Query(ctx, `
		SELECT run_id::text, SUM(compute_cost_microusd)::bigint
		FROM billing_cost_events
		WHERE project_id = $1 AND run_id = ANY($2::uuid[]) AND idempotency_key = 'strait:cost_recorded:' || run_id::text
		GROUP BY run_id`, projectID, runIDs)
	if err != nil {
		return nil, fmt.Errorf("list run costs: %w", err)
	}
	var (
		runID string
		cost  int64
	)
	if _, err := pgx.ForEachRow(rows, []any{&runID, &cost}, func() error {
		costs[runID] = cost
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list run costs: %w", err)
	}
	return costs, nil
}
