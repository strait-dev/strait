package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// A dead letter is hidden once the caps or the age limit of the dead letter queue mask it
// (dlq_caps.go, dlq_trim.go), which sets visible_until. To a caller a hidden run does not exist: every
// read that serves one uses visibleRun or ListHiddenRunIDs, and only the dead letter lists, an unmask
// and a purge name it. GetRun still returns it, because the engine reads the parents and the
// dependencies of other runs through it.

// visibleRun is the clause over runs r that leaves out the hidden ones.
const visibleRun = "(r.visible_until IS NULL OR r.visible_until > now())"

// visibleWait is the clause over run_waits that leaves out the waits of hidden runs: a wait carries
// the payload the run asked with and the answer it got. A pipeline run is never hidden.
const visibleWait = `NOT EXISTS (SELECT 1 FROM runs hidden WHERE hidden.id = run_waits.job_run_id AND hidden.kind <> 'pipeline' AND hidden.visible_until <= now())`

// stepOfVisibleRun is the condition over pipeline_step_runs that leaves out the steps whose job run is hidden.
// A step keeps its own copy of the output and the error of its run.
const stepOfVisibleRun = `NOT EXISTS (SELECT 1 FROM runs hidden WHERE hidden.id = pipeline_step_runs.job_run_id AND hidden.kind <> 'pipeline' AND hidden.visible_until <= now())`

// ListHiddenRunIDs returns those of the ids that name hidden runs of the scope. It reads the runs
// themselves, so it also answers for a copy of a run that was cached before the run was hidden.
func (q *Queries) ListHiddenRunIDs(ctx context.Context, scope TenantScope, ids []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListHiddenRunIDs")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list hidden run ids: %w", err)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	args := sqlArgs{ids, projectID}
	rows, err := q.db.Query(ctx, `
		SELECT r.id::text FROM runs r
		WHERE r.id = ANY($1::uuid[]) AND r.project_id = $2 AND r.kind <> 'pipeline' AND NOT `+visibleRun+
		inEnvironment(&args, "r.environment_id", environmentID), args...)
	if err != nil {
		return nil, fmt.Errorf("list hidden run ids: %w", err)
	}
	hidden, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list hidden run ids: %w", err)
	}
	return hidden, nil
}
