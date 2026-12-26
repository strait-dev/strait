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

// runOfPausedPipeline is the condition that run r executes a step of a pipeline run that is paused. OFFSET 0
// keeps the planner from turning the condition into a join that reads every run to find the paused pipeline runs:
// it is asked of each due run, by index.
const runOfPausedPipeline = `EXISTS (
	SELECT 1 FROM pipeline_step_runs s JOIN runs p ON p.id = s.pipeline_run_id
	WHERE s.job_run_id = r.id AND p.kind = 'pipeline' AND p.state = 'paused' OFFSET 0)`

// releaseDueRunsSQL queues at most $1 runs r that due selects, in the given order, and leaves the ones a
// paused pipeline run holds. The rows of the pipeline runs are locked before any job run, the order
// of every writer of both (specs/lockorder), and stay locked until the commit: a pause that comes
// meanwhile waits, and then finds the runs queued here (specs/pipelinepause).
func releaseDueRunsSQL(due, order, set string) string {
	return buildMoveRunsSQL(false, movesNoJobRun,
		// run-kinds: job, workflow, agent, external. due finds them by index_state.
		`SELECT r.id FROM runs r WHERE (SELECT count(*) FROM unpaused_pipelines) >= 0
		   AND r.id IN (SELECT id FROM due_runs) AND `+due+`
		   AND NOT EXISTS (SELECT 1 FROM pipeline_step_runs s
			WHERE s.job_run_id = r.id AND s.pipeline_run_id NOT IN (SELECT id FROM unpaused_pipelines))
		 ORDER BY `+order+` FOR UPDATE OF r`,
		"TRUE", set, releasedRunsSelect(), runLateClaimEffect,
		// run-kinds: job, workflow, agent, external. due finds them by index_state.
		`due_runs AS MATERIALIZED (
	SELECT r.id FROM runs r WHERE `+due+` AND NOT `+runOfPausedPipeline+`
	ORDER BY `+order+` LIMIT $1
)`,
		`unpaused_pipelines AS MATERIALIZED (
	SELECT p.id FROM runs p WHERE p.kind = 'pipeline' AND p.state <> 'paused' AND p.id IN (
		SELECT s.pipeline_run_id FROM pipeline_step_runs s WHERE s.job_run_id IN (SELECT id FROM due_runs))
	ORDER BY p.id FOR SHARE
)`)
}

// ActivateScheduledRuns queues at most limit scheduled runs whose time has come, oldest first. The
// start window of a run begins when it is queued, so a release that is late takes none of it.
func ActivateScheduledRuns(ctx context.Context, db DBTX, limit int) ([]*domain.JobRun, error) {
	query := releaseDueRunsSQL(
		`r.state = 'scheduled' AND r.index_state = 'scheduled' AND r.scheduled_at <= now()`,
		"r.scheduled_at, r.id",
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(), expires_at = `+runWindowFrom("now()"),
	)
	runs, err := queryReleasedRuns(ctx, db, query, limit)
	if err != nil {
		return nil, fmt.Errorf("activate scheduled runs: %w", err)
	}
	return runs, nil
}

// RequeuePausedRuns queues the paused job runs of a pipeline run again, except one that a budget
// holds, which only the end of the hold releases. Their open attempt continues, so a pause does not
// spend an attempt. A retry that is not due yet keeps its time, and ReleaseDueRetries sends its ready
// event. The start window of a run that never started begins again.
func RequeuePausedRuns(ctx context.Context, db DBTX, pipelineRunID string) ([]*domain.JobRun, error) {
	query := quietMoveRunsSQL(
		// state-ok: the steps of the pipeline run name their runs by id.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		pipelineRunMembers+` AND r.state = 'paused' AND NOT EXISTS (
			SELECT 1 FROM cost_holds h WHERE h.run_id = r.id AND h.released_at IS NULL
			  AND (COALESCE(h.run_generation, 0) = 0 OR h.run_generation = r.ready_generation))
		 ORDER BY r.id FOR UPDATE OF r`,
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(),
		 started_at = NULL, finished_at = NULL,
		 next_retry_at = CASE WHEN r.next_retry_at > now() THEN r.next_retry_at END,
		 expires_at = CASE WHEN `+RunNeverStarted("r")+`
			THEN now() + (r.expires_at - COALESCE(r.queued_at, r.created_at)) ELSE r.expires_at END`,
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
	query := releaseDueRunsSQL(
		`r.state = 'waiting' AND r.index_state = 'waiting' AND r.next_retry_at <= now()`,
		"r.next_retry_at, r.id",
		`state = 'queued', ready_generation = r.ready_generation + 1, queued_at = now(), next_retry_at = NULL`,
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
