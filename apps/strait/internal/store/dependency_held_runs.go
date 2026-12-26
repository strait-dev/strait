package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// HeldRunCursor is the place a pass of the held-run sweep stopped: the last run it read. The
// next page starts after it.
type HeldRunCursor struct {
	CreatedAt time.Time
	ID        string
}

// ListHeldRuns lists at most limit runs held on their job's dependencies across every project,
// oldest first, starting after the cursor (the first run when it is nil). Such a run was created
// waiting and never started, and has no wake time: a run that started and went back to waiting
// holds an event or a child wait, and one with a wake time is snoozed, and only their own wake
// may end them.
//
// Pages are keyed by (created_at, id), which no write changes, so a pass that reads page after
// page lists each run it can see once however many older runs wait on a dependency that has not
// ended. The list the pipeline callback reads is cut at a fixed number of the oldest held runs
// and so can hide a newer one.
func (q *Queries) ListHeldRuns(ctx context.Context, system SystemScope, after *HeldRunCursor, limit int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListHeldRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list held runs: %w", err)
	}
	if limit <= 0 {
		limit = 200
	}
	span.SetAttributes(attribute.Int("limit", limit))

	var runs []domain.JobRun
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		args := []any{limit}
		keyset := ""
		if after != nil {
			keyset = " AND (r.created_at, r.id) > ($2, $3)"
			args = append(args, after.CreatedAt, after.ID)
		}
		// run-kinds: job. The statement names the job.
		rows, err := tq.db.Query(ctx, `SELECT `+runSelectColumns()+`
			FROM runs r
			WHERE r.state = 'waiting' AND r.index_state = 'waiting' AND r.next_retry_at IS NULL AND r.started_at IS NULL
			  AND EXISTS (SELECT 1 FROM job_dependencies d WHERE d.job_id = r.definition_id)`+keyset+`
			ORDER BY r.created_at, r.id
			LIMIT $1`, args...)
		if err != nil {
			return err
		}
		defer rows.Close()

		runs = make([]domain.JobRun, 0, limit)
		for rows.Next() {
			run, err := dbscan.ScanRun(rows)
			if err != nil {
				return fmt.Errorf("scan: %w", err)
			}
			runs = append(runs, *run)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("list held runs: %w", err)
	}
	return runs, nil
}
