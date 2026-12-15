package store

import (
	"context"
	"fmt"
	"strings"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// Moves that make runs ready to claim. Each returns the runs it released with their ready
// generation, so the caller can send their ready events in the same transaction.

// runWindowFrom is the expires_at of runs alias r with its start window moved to begin at from.
// The window of a stored run begins at the later of its scheduled time and its creation, so a
// statement that also writes scheduled_at reads the old one here.
func runWindowFrom(from string) string {
	return from + " + (r.expires_at - GREATEST(r.scheduled_at, r.created_at))"
}

// ActivateScheduledRuns queues at most limit scheduled runs whose time has come, oldest first. The
// start window of a run begins when it is queued, so a release that is late takes none of it.
func ActivateScheduledRuns(ctx context.Context, db DBTX, limit int) ([]*domain.JobRun, error) {
	query := quietMoveRunsSQL(
		// run-kinds: job, workflow, agent, external. It finds runs by index_state.
		`SELECT id FROM runs WHERE state = 'scheduled' AND index_state = 'scheduled' AND scheduled_at <= now()
		 ORDER BY scheduled_at, id LIMIT $1 FOR UPDATE`,
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(), expires_at = `+runWindowFrom("now()"),
		releasedRunsSelect(),
	)
	runs, err := queryReleasedRuns(ctx, db, query, limit)
	if err != nil {
		return nil, fmt.Errorf("activate scheduled runs: %w", err)
	}
	return runs, nil
}

// RequeuePausedRuns queues the paused job runs of a pipeline run again. Their open attempt
// continues, so a pause does not spend an attempt.
func RequeuePausedRuns(ctx context.Context, db DBTX, pipelineRunID string) ([]*domain.JobRun, error) {
	query := quietMoveRunsSQL(
		// state-ok: the steps of the pipeline run name their runs by id.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		pipelineRunMembers+` AND r.state = 'paused' ORDER BY r.id FOR UPDATE OF r`,
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(),
		 started_at = NULL, finished_at = NULL, next_retry_at = NULL`,
		releasedRunsSelect(),
	)
	runs, err := queryReleasedRuns(ctx, db, query, pipelineRunID)
	if err != nil {
		return nil, fmt.Errorf("requeue paused runs: %w", err)
	}
	return runs, nil
}

// WakeSnoozedRuns queues at most limit snoozed runs whose wake time has come. A snoozed run is
// a waiting run with a retry time; a run waiting for an event or a child has none.
func WakeSnoozedRuns(ctx context.Context, db DBTX, limit int) ([]*domain.JobRun, error) {
	query := quietMoveRunsSQL(
		// run-kinds: job, workflow, agent, external. It finds runs by index_state.
		`SELECT id FROM runs WHERE state = 'waiting' AND index_state = 'waiting' AND next_retry_at <= now()
		 ORDER BY next_retry_at, id LIMIT $1 FOR UPDATE`,
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(), next_retry_at = NULL`,
		releasedRunsSelect(),
	)
	runs, err := queryReleasedRuns(ctx, db, query, limit)
	if err != nil {
		return nil, fmt.Errorf("wake snoozed runs: %w", err)
	}
	return runs, nil
}

// ReleaseDueRetries clears the retry time of at most limit queued runs whose retry is due. Each
// returned run carries the time its retry was due in NextRetryAt.
func ReleaseDueRetries(ctx context.Context, db DBTX, limit int) ([]*domain.JobRun, error) {
	columns := strings.Replace(RunColumns("m", "NULL::timestamptz"), "m.next_retry_at", "m.due_at", 1)
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `
WITH due AS (
	SELECT id FROM runs WHERE state = 'queued' AND index_state = 'active' AND next_retry_at <= now()
	ORDER BY next_retry_at, id LIMIT $1 FOR UPDATE
),
moved AS (
	UPDATE runs r SET next_retry_at = NULL
	FROM due d
	WHERE r.id = d.id
	RETURNING old.next_retry_at AS due_at, r.*
)
SELECT ` + columns + `, m.ready_generation FROM moved m ORDER BY m.due_at, m.id`
	runs, err := queryReleasedRuns(ctx, db, query, limit)
	if err != nil {
		return nil, fmt.Errorf("release due retries: %w", err)
	}
	return runs, nil
}

func releasedRunsSelect() string {
	return "SELECT " + RunColumns("m", "NULL::timestamptz") +
		", m.ready_generation FROM moved m ORDER BY m.created_at, m.id"
}

func queryReleasedRuns(ctx context.Context, db DBTX, query string, args ...any) ([]*domain.JobRun, error) {
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []*domain.JobRun
	for rows.Next() {
		run, err := dbscan.ScanClaimedRun(rows)
		if err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}
