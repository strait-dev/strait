package testutil

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RollUpRuns adds every finished run in the database to the job health rollup,
// as the outbox relay does for the runs the engine finishes. It is for tests
// that insert finished runs directly, which publishes no event. Call it once:
// the rollup adds what it is given.
func RollUpRuns(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `
		SELECT project_id, definition_id, created_at, state, COALESCE(failure_reason, ''), started_at, finished_at
		FROM runs
		WHERE definition_id IS NOT NULL
			AND state IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')`)
	if err != nil {
		return fmt.Errorf("list finished runs: %w", err)
	}
	samples, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (store.JobRunSample, error) {
		var (
			sample            store.JobRunSample
			state             string
			started, finished *time.Time
		)
		if err := row.Scan(&sample.ProjectID, &sample.JobID, &sample.CreatedAt, &state,
			&sample.FailureReason, &started, &finished); err != nil {
			return sample, err
		}
		sample.State = domain.RunStateName(state)
		if started != nil && finished != nil {
			duration := finished.Sub(*started)
			sample.Duration = &duration
		}
		return sample, nil
	})
	if err != nil {
		return fmt.Errorf("read finished runs: %w", err)
	}
	return store.New(pool).FoldJobRunStats(ctx, store.NewSystemScope("test-rollup"), samples)
}
