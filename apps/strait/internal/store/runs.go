package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

// CreateRun inserts a run with its run.created event. A run with no state is queued, or
// scheduled when its scheduled time is ahead.
func (q *Queries) CreateRun(ctx context.Context, run *domain.JobRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRun")
	defer span.End()

	insert, err := PrepareRunInsert(run)
	if err != nil {
		return fmt.Errorf("create run: %w", err)
	}
	if err := InsertRun(ctx, q.db, run, insert); err != nil {
		if errors.Is(err, domain.ErrIdempotencyConflict) {
			return domain.ErrIdempotencyConflict
		}
		return fmt.Errorf("create run: %w", err)
	}
	return nil
}

// queryRuns runs a SELECT of runSelectColumns and scans every row.
func (q *Queries) queryRuns(ctx context.Context, op, query string, args ...any) ([]domain.JobRun, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	runs := make([]domain.JobRun, 0, 16)
	for rows.Next() {
		run, err := dbscan.ScanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("%s scan: %w", op, err)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return runs, nil
}

// GetRunStatus returns the state of a run.
func (q *Queries) GetRunStatus(ctx context.Context, id string) (domain.RunStateName, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunStatus")
	defer span.End()

	var status domain.RunStateName
	if err := q.db.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, id).Scan(&status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrRunNotFound
		}
		return "", fmt.Errorf("get run status: %w", err)
	}
	return status, nil
}

// RunTokenState is what a run token is checked against.
type RunTokenState struct {
	State           domain.RunStateName
	Attempt         int
	ClaimGeneration int64
	ProjectID       string
}

// GetRunTokenState returns what a run token is checked against, or ErrRunNotFound.
func (q *Queries) GetRunTokenState(ctx context.Context, id string) (RunTokenState, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunTokenState")
	defer span.End()

	var run RunTokenState
	err := q.db.QueryRow(ctx, `SELECT state, attempt, ready_generation, project_id FROM runs WHERE id = $1`, id).
		Scan(&run.State, &run.Attempt, &run.ClaimGeneration, &run.ProjectID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RunTokenState{}, ErrRunNotFound
		}
		return RunTokenState{}, fmt.Errorf("get run token state: %w", err)
	}
	return run, nil
}

// EnsureRunActiveForAttempt returns ErrRunConflict unless the run is running or waiting on the
// given attempt.
func (q *Queries) EnsureRunActiveForAttempt(ctx context.Context, id string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureRunActiveForAttempt")
	defer span.End()

	var exists bool
	err := q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM runs WHERE id = $1 AND attempt = $2 AND state IN ('running', 'waiting') AND `+runHeldClaim("runs", 3)+`
		)`, id, attempt, runClaimParam(ctx, id)).Scan(&exists)
	if err != nil {
		return fmt.Errorf("ensure active run: %w", err)
	}
	if !exists {
		return fmt.Errorf("%w: run %s is not active for attempt %d", ErrRunConflict, id, attempt)
	}
	return nil
}

// GetRun returns one run, or ErrRunNotFound.
func (q *Queries) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRun")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + ` FROM runs r WHERE r.id = $1`
	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRunNotFound
		}
		return nil, fmt.Errorf("get run: %w", err)
	}
	return run, nil
}

// GetRunWithCacheVersion is GetRun with the version that orders two reads of the run.
func (q *Queries) GetRunWithCacheVersion(ctx context.Context, id string) (*domain.JobRun, int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunWithCacheVersion")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `, ` + runCacheVersionColumn + ` FROM runs r WHERE r.id = $1`
	run, err := dbscan.ScanRunWithCacheVersion(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, ErrRunNotFound
		}
		return nil, 0, fmt.Errorf("get run: %w", err)
	}
	return run, run.CacheVersion, nil
}

// GetRunByIdempotencyKey returns the newest run of the job that holds the key: an unfinished
// one, or one that finished in the last 24 hours. It returns nil when there is none.
func (q *Queries) GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunByIdempotencyKey")
	defer span.End()

	// Backed by idx_runs_idempotency, which does not cover state, so a finishing run does not
	// write the index.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.definition_id = $1
		  AND r.idempotency_key = $2
		  AND (
		    r.state IN ` + runUnfinishedStates + `
		    OR (r.state IN ('completed', 'failed', 'timed_out', 'canceled', 'dead_letter')
		        AND r.finished_at > now() - INTERVAL '24 hours')
		  )
		ORDER BY r.created_at DESC
		LIMIT 1`

	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, query, jobID, idempotencyKey))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get run by idempotency key: %w", err)
	}
	return run, nil
}

// FindRecentRunByPayload returns the newest run of the job with the same payload created since
// the given time, or nil.
func (q *Queries) FindRecentRunByPayload(ctx context.Context, jobID string, payload json.RawMessage, since time.Time) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FindRecentRunByPayload")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.definition_id = $1
		  AND r.payload = $2::jsonb
		  AND r.created_at >= $3
		ORDER BY r.created_at DESC
		LIMIT 1`

	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, query, jobID, dbscan.NilIfEmptyRawMessage(payload), since))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("find recent run by payload: %w", err)
	}
	return run, nil
}

// CountRunsForJobSince counts the runs of a job created since the given time.
func (q *Queries) CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunsForJobSince")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `SELECT count(*) FROM runs WHERE definition_id = $1 AND created_at >= $2`,
		jobID, since).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count runs for job since: %w", err)
	}
	return count, nil
}

// CountActiveRunsForJob counts the unfinished runs of a job.
func (q *Queries) CountActiveRunsForJob(ctx context.Context, jobID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActiveRunsForJob")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs
		WHERE definition_id = $1 AND state IN `+runUnfinishedStates,
		jobID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active runs for job: %w", err)
	}
	return count, nil
}

// AreAllDescendantsTerminal reports whether every child, grandchild and so on has finished.
func (q *Queries) AreAllDescendantsTerminal(ctx context.Context, parentRunID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AreAllDescendantsTerminal")
	defer span.End()

	query := `
		WITH RECURSIVE descendants AS (
			SELECT r.id, r.state, 1 AS depth FROM runs r WHERE r.parent_run_id = $1
			UNION ALL
			SELECT r.id, r.state, d.depth + 1
			FROM runs r
			JOIN descendants d ON r.parent_run_id = d.id
			WHERE d.depth < 100
		)
		SELECT count(*)
		FROM descendants
		WHERE state NOT IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')`

	var nonTerminalCount int
	if err := q.db.QueryRow(ctx, query, parentRunID).Scan(&nonTerminalCount); err != nil {
		return false, fmt.Errorf("check descendants terminal: %w", err)
	}
	return nonTerminalCount == 0, nil
}

// SumRunCostMicrousd returns the recorded launch compute cost for a single run.
func (q *Queries) SumRunCostMicrousd(ctx context.Context, runID string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SumRunCostMicrousd")
	defer span.End()

	query := `
		SELECT COALESCE(SUM(compute_cost_microusd), 0)
		FROM billing_cost_events
		WHERE idempotency_key = 'strait:cost_recorded:' || $1`
	var total int64
	if err := q.db.QueryRow(ctx, query, runID).Scan(&total); err != nil {
		return 0, fmt.Errorf("sum run cost: %w", err)
	}
	return total, nil
}

// SumProjectDailyCostMicrousd returns today's launch compute cost for a project.
func (q *Queries) SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SumProjectDailyCostMicrousd")
	defer span.End()

	tz := timezone
	if tz == "" {
		tz = "UTC"
	}

	query := `
		SELECT COALESCE(SUM(compute_cost_microusd), 0)
		FROM billing_cost_events
		WHERE project_id = $1
		  AND created_at >= (date_trunc('day', NOW() AT TIME ZONE $2) AT TIME ZONE $2)
		  AND created_at < ((date_trunc('day', NOW() AT TIME ZONE $2) + INTERVAL '1 day') AT TIME ZONE $2)
	`
	var total int64
	if err := q.db.QueryRow(ctx, query, projectID, tz).Scan(&total); err != nil {
		return 0, fmt.Errorf("sum project daily cost: %w", err)
	}
	return total, nil
}

// ListRunsByJob lists the runs of a job, newest first.
func (q *Queries) ListRunsByJob(ctx context.Context, jobID string, limit, offset int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByJob")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.definition_id = $1
		ORDER BY r.created_at DESC LIMIT $2 OFFSET $3`
	return q.queryRuns(ctx, "list runs by job", query, jobID, limit, offset)
}

// runListFilter is the optional part of a project's run list.
type runListFilter struct {
	status          *domain.RunStateName
	statuses        []domain.RunStateName
	tagKey          string
	tagValue        string
	environmentID   *string
	metadataKey     *string
	metadataValue   *string
	triggeredBy     *string
	batchID         *string
	payloadContains json.RawMessage
	executionMode   *domain.ExecutionMode
	failureReason   *domain.FailureReason
	limit           int
	cursor          *time.Time
}

// conditions returns the join and the WHERE terms of the filter over runs r.
func (f runListFilter) conditions(args *sqlArgs) (join string, where []string) {
	if f.status != nil {
		where = append(where, "r.state = "+args.add(string(*f.status)))
	} else if len(f.statuses) > 0 {
		states := make([]string, 0, len(f.statuses))
		for _, s := range f.statuses {
			states = append(states, string(s))
		}
		where = append(where, "r.state = ANY("+args.add(states)+")")
	}
	if f.tagKey != "" {
		if f.tagValue == "" {
			where = append(where, "r.tags ? "+args.add(f.tagKey))
		} else {
			key := args.add(f.tagKey)
			where = append(where, "r.tags ->> "+key+" = "+args.add(f.tagValue))
		}
	}
	if f.environmentID != nil && *f.environmentID != "" {
		join = " JOIN jobs j ON j.id = r.definition_id"
		where = append(where, "j.environment_id = "+args.add(*f.environmentID))
	}
	if f.metadataKey != nil {
		if f.metadataValue == nil {
			where = append(where, "r.metadata ? "+args.add(*f.metadataKey))
		} else {
			key := args.add(*f.metadataKey)
			where = append(where, "r.metadata ->> "+key+" = "+args.add(*f.metadataValue))
		}
	}
	if f.triggeredBy != nil {
		where = append(where, "r.triggered_by = "+args.add(*f.triggeredBy))
	}
	if f.batchID != nil {
		where = append(where, "r.batch_id = "+args.add(*f.batchID))
	}
	if len(f.payloadContains) > 0 {
		where = append(where, "r.payload @> "+args.add(f.payloadContains)+"::jsonb")
	}
	if f.executionMode != nil {
		where = append(where, "r.execution_mode = "+args.add(string(*f.executionMode)))
	}
	if f.failureReason != nil {
		where = append(where, "r.failure_reason = "+args.add(*f.failureReason))
	}
	if f.cursor != nil {
		where = append(where, "r.created_at < "+args.add(*f.cursor))
	}
	return join, where
}

func (q *Queries) listRuns(ctx context.Context, op, projectID string, filter runListFilter) ([]domain.JobRun, error) {
	var args sqlArgs
	projectTerm := "r.project_id = " + args.add(projectID)
	join, terms := filter.conditions(&args)
	where := append([]string{projectTerm}, terms...)

	query := `SELECT ` + runSelectColumns() + ` FROM runs r` + join +
		` WHERE ` + strings.Join(where, " AND ") +
		` ORDER BY r.created_at DESC LIMIT ` + args.add(filter.limit)
	return q.queryRuns(ctx, op, query, args...)
}

// ListRunsByProject lists the runs of a project, newest first.
func (q *Queries) ListRunsByProject(ctx context.Context, projectID string, status *domain.RunStateName, metadataKey, metadataValue, triggeredBy, batchID *string, payloadContains json.RawMessage, executionMode *domain.ExecutionMode, failureReason *domain.FailureReason, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByProject")
	defer span.End()

	return q.listRuns(ctx, "list runs by project", projectID, runListFilter{
		status:          status,
		metadataKey:     metadataKey,
		metadataValue:   metadataValue,
		triggeredBy:     triggeredBy,
		batchID:         batchID,
		payloadContains: payloadContains,
		executionMode:   executionMode,
		failureReason:   failureReason,
		limit:           limit,
		cursor:          cursor,
	})
}

// ListRunsByProjectFiltered is ListRunsByProject with state set, tag and environment filters.
func (q *Queries) ListRunsByProjectFiltered(ctx context.Context, projectID string, status *domain.RunStateName, statuses []domain.RunStateName, tagKey, tagValue string, environmentID *string, metadataKey, metadataValue, triggeredBy, batchID *string, payloadContains json.RawMessage, executionMode *domain.ExecutionMode, failureReason *domain.FailureReason, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByProjectFiltered")
	defer span.End()

	return q.listRuns(ctx, "list runs by project filtered", projectID, runListFilter{
		status:          status,
		statuses:        statuses,
		tagKey:          tagKey,
		tagValue:        tagValue,
		environmentID:   environmentID,
		metadataKey:     metadataKey,
		metadataValue:   metadataValue,
		triggeredBy:     triggeredBy,
		batchID:         batchID,
		payloadContains: payloadContains,
		executionMode:   executionMode,
		failureReason:   failureReason,
		limit:           limit,
		cursor:          cursor,
	})
}

// ListRunsByTag lists the project's runs that carry a tag, newest first.
func (q *Queries) ListRunsByTag(ctx context.Context, projectID, tagKey, tagValue string, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByTag")
	defer span.End()

	return q.listRuns(ctx, "list runs by tag", projectID, runListFilter{
		tagKey: tagKey, tagValue: tagValue, limit: limit, cursor: cursor,
	})
}

// ListFinishedRunsSince pages the project's finished runs by finish time and id.
func (q *Queries) ListFinishedRunsSince(ctx context.Context, projectID string, since time.Time, sinceRunID string, limit int) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFinishedRunsSince")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.project_id = $1
		  AND r.state IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')
		  AND (r.finished_at > $2 OR (r.finished_at = $2 AND r.id > COALESCE(NULLIF($3::text, '')::uuid, '00000000-0000-0000-0000-000000000000'::uuid)))
		ORDER BY r.finished_at, r.id
		LIMIT $4`
	return q.queryRuns(ctx, "list finished runs since", query, projectID, since, sinceRunID, limit)
}

// ListStaleRuns lists running runs whose attempt stopped heartbeating or outlived its lease,
// oldest heartbeat first. A worker-mode run is listed only when no worker task is open for its
// attempt: with an open task the worker gateway recovers it, and without one (the process died
// between the claim and the assignment) nothing else would. Each run carries its claim
// generation, so the caller can fence its writes on the claim it judged stale.
func (q *Queries) ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStaleRuns")
	defer span.End()

	query := `/* action=reaper */ SELECT ` + RunColumns("r", "a.heartbeat_at") + `, r.ready_generation
		FROM runs r
		JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
		WHERE r.state = 'running'
		  AND (a.heartbeat_at < now() - $1::interval OR a.lease_expires_at < now())
		  AND (r.execution_mode <> 'worker' OR NOT EXISTS (
		    SELECT 1 FROM worker_tasks wt
		    WHERE wt.run_id = r.id AND wt.attempt = r.attempt
		      AND wt.status IN ('assigned', 'accepted', 'result_received', 'finalizing')
		  ))
		ORDER BY a.heartbeat_at
		LIMIT 1000`
	claimed, err := queryReleasedRuns(ctx, q.db, query, threshold)
	if err != nil {
		return nil, fmt.Errorf("list stale runs: %w", err)
	}
	return lo.Map(claimed, func(run *domain.JobRun, _ int) domain.JobRun { return *run }), nil
}

// ListDueRuns lists scheduled runs whose time has come.
func (q *Queries) ListDueRuns(ctx context.Context) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDueRuns")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.state = 'scheduled' AND r.scheduled_at <= now()
		ORDER BY r.scheduled_at LIMIT 1000`
	return q.queryRuns(ctx, "list due runs", query)
}

// ListExpiredRuns lists runs that were not started before their start deadline. A run that has
// made an attempt is past it: only its run timeout limits the waits that follow.
func (q *Queries) ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListExpiredRuns")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.state IN ('scheduled', 'queued') AND r.expires_at <= now()
		  AND ` + RunNeverStarted("r") + `
		ORDER BY r.expires_at LIMIT 1000`
	return q.queryRuns(ctx, "list expired runs", query)
}

// ListRunsPastDeadline lists the runs whose run timeout has passed, oldest deadline first.
func (q *Queries) ListRunsPastDeadline(ctx context.Context) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsPastDeadline")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.state IN ('queued', 'running', 'waiting', 'paused') AND r.deadline_at <= now()
		ORDER BY r.deadline_at LIMIT 1000`
	return q.queryRuns(ctx, "list runs past deadline", query)
}

// ListChildRuns lists the children of a run, oldest first.
func (q *Queries) ListChildRuns(ctx context.Context, parentRunID string, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListChildRuns")
	defer span.End()

	args := sqlArgs{parentRunID}
	query := `SELECT ` + runSelectColumns() + ` FROM runs r WHERE r.parent_run_id = $1`
	if cursor != nil {
		query += " AND r.created_at < " + args.add(*cursor)
	}
	query += " ORDER BY r.created_at LIMIT " + args.add(limit)
	return q.queryRuns(ctx, "list child runs", query, args...)
}

// DeleteTerminalRunsPastRetention deletes finished runs older than their retention, at most
// 5000 per call. Runs created in the current month are kept.
func (q *Queries) DeleteTerminalRunsPastRetention(ctx context.Context, shortRetention, longRetention time.Duration) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteTerminalRunsPastRetention")
	defer span.End()

	shortCutoff := time.Now().Add(-shortRetention)
	longCutoff := time.Now().Add(-longRetention)

	query := "/* action=reaper */ " + runDeleteSQL(`
		SELECT id FROM runs
		WHERE finished_at IS NOT NULL
		  AND created_at < $3
		  AND ((state IN ('completed', 'failed', 'canceled', 'expired') AND finished_at <= $1)
		       OR (state = 'timed_out' AND finished_at <= $2))
		ORDER BY id
		LIMIT 5000
		FOR UPDATE`)

	var deleted int64
	if err := q.db.QueryRow(ctx, query, shortCutoff, longCutoff, beginningOfMonth(time.Now())).Scan(&deleted); err != nil {
		return 0, fmt.Errorf("delete terminal runs past retention: %w", err)
	}
	return deleted, nil
}

// beginningOfMonth returns midnight on the first day of t's month in UTC.
// Converts t to UTC first so the calendar fields (Year, Month) are correct
// regardless of the host's local timezone.
func beginningOfMonth(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// QueueJobDepth represents the queue depth for a single job.
type QueueJobDepth struct {
	JobID                    string
	QueuedCount              int
	QueueDepthAlertThreshold int
}

// ListQueueDepthByJob lists the jobs whose queued runs reached their alert threshold.
func (q *Queries) ListQueueDepthByJob(ctx context.Context) ([]QueueJobDepth, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListQueueDepthByJob")
	defer span.End()

	query := `
		SELECT r.definition_id, count(*), j.queue_depth_alert_threshold
		FROM runs r
		JOIN jobs j ON j.id = r.definition_id
		WHERE r.state = 'queued'
		  AND j.queue_depth_alert_threshold IS NOT NULL
		GROUP BY r.definition_id, j.queue_depth_alert_threshold
		HAVING count(*) >= j.queue_depth_alert_threshold`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list queue depth by job: %w", err)
	}
	defer rows.Close()

	var results []QueueJobDepth
	for rows.Next() {
		var d QueueJobDepth
		if err := rows.Scan(&d.JobID, &d.QueuedCount, &d.QueueDepthAlertThreshold); err != nil {
			return nil, fmt.Errorf("scan queue depth: %w", err)
		}
		results = append(results, d)
	}
	return results, rows.Err()
}

// GetDebugBundle returns a run with its timeline, checkpoints, outputs and resource samples.
func (q *Queries) GetDebugBundle(ctx context.Context, runID string) (*domain.DebugBundle, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetDebugBundle")
	defer span.End()

	// Refuse to materialize a debug bundle for runs that the DLQ
	// age-out / explicit mask flow has hidden. Masked rows carry rich
	// PII (raw payloads, prompts, tool outputs) that operators have
	// already chosen to take out of circulation; surfacing them via
	// the debug endpoint would defeat that decision. UnmaskDLQRun is
	// the supported path back to visibility.
	var visibleUntil *time.Time
	if err := q.db.QueryRow(ctx, `SELECT visible_until FROM runs WHERE id = $1`, runID).Scan(&visibleUntil); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRunNotFound
		}
		return nil, fmt.Errorf("get debug bundle visibility: %w", err)
	}
	if visibleUntil != nil && !visibleUntil.After(time.Now()) {
		return nil, ErrRunNotFound
	}

	run, err := q.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}

	events, err := q.ListEvents(ctx, runID, 10000, nil)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle events: %w", err)
	}

	checkpoints, err := q.ListRunCheckpoints(ctx, runID, 1000, nil)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle checkpoints: %w", err)
	}

	outputs, err := q.ListRunOutputs(ctx, runID, 10000, nil)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle outputs: %w", err)
	}

	resourceSnapshots, err := q.ListRunResourceSnapshots(ctx, runID, nil, nil, 1000)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle resource snapshots: %w", err)
	}

	return &domain.DebugBundle{
		Run:               run,
		Events:            events,
		Checkpoints:       checkpoints,
		Outputs:           outputs,
		ResourceSnapshots: resourceSnapshots,
	}, nil
}

// ListRunLineage lists the continuation chain the run belongs to, root first.
func (q *Queries) ListRunLineage(ctx context.Context, runID string, limit int, _ *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunLineage")
	defer span.End()

	// Walk backward to find the root of the lineage chain.
	rootID := runID
	for range 20 { // safety bound
		var continuationOf *string
		err := q.db.QueryRow(ctx, "SELECT continued_from_run_id FROM runs WHERE id = $1", rootID).Scan(&continuationOf)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				break
			}
			return nil, fmt.Errorf("list run lineage walk: %w", err)
		}
		if continuationOf == nil || *continuationOf == "" {
			break
		}
		rootID = *continuationOf
	}

	// Walk forward from root via recursive CTE.
	query := `
		WITH RECURSIVE lineage AS (
			SELECT id FROM runs WHERE id = $1
			UNION ALL
			SELECT n.id FROM runs n JOIN lineage l ON n.continued_from_run_id = l.id
		)
		SELECT ` + runSelectColumns() + `
		FROM lineage l
		JOIN runs r ON r.id = l.id
		ORDER BY r.lineage_depth
		LIMIT $2`
	return q.queryRuns(ctx, "list run lineage", query, rootID, limit)
}

// GetRunsByIDs returns the runs that exist among ids, by id.
func (q *Queries) GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunsByIDs")
	defer span.End()
	if len(ids) == 0 {
		return nil, nil
	}
	runs, err := q.queryRuns(ctx, "get runs by ids",
		`SELECT `+runSelectColumns()+` FROM runs r WHERE r.id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	result := make(map[string]*domain.JobRun, len(runs))
	for i := range runs {
		result[runs[i].ID] = &runs[i]
	}
	return result, nil
}

// DeleteExpiredIdempotencyEntries removes rows from job_run_idempotency
// where expires_at has passed. Used by the idempotency GC to bound the
// table size. The limit caps each call so a large purge is spread across
// multiple ticks.
func (q *Queries) DeleteExpiredIdempotencyEntries(ctx context.Context, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteExpiredIdempotencyEntries")
	defer span.End()

	if limit <= 0 {
		limit = 10000
	}
	const sql = `
		WITH victims AS (
			SELECT job_id, idempotency_key
			FROM job_run_idempotency
			WHERE expires_at IS NOT NULL
			  AND expires_at < NOW()
			LIMIT $1
		)
		DELETE FROM job_run_idempotency
		USING victims
		WHERE job_run_idempotency.job_id = victims.job_id
		  AND job_run_idempotency.idempotency_key = victims.idempotency_key`
	tag, err := q.db.Exec(ctx, sql, limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency entries: %w", err)
	}
	return tag.RowsAffected(), nil
}

// CountRunIterations returns the number of iterations recorded for a run.
func (q *Queries) CountRunIterations(ctx context.Context, runID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunIterations")
	defer span.End()

	query := `SELECT COUNT(*) FROM run_iterations WHERE run_id = $1`
	var count int
	if err := q.db.QueryRow(ctx, query, runID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count run iterations: %w", err)
	}
	return count, nil
}

// CreateRunIteration inserts a new run iteration record.
func (q *Queries) CreateRunIteration(ctx context.Context, iter *domain.RunIteration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunIteration")
	defer span.End()

	if iter.ID == "" {
		iter.ID = uuid.Must(uuid.NewV7()).String()
	}

	query := `
		INSERT INTO run_iterations (id, run_id, iteration, description)
		VALUES ($1, $2, $3, $4)
		RETURNING created_at`

	err := q.db.QueryRow(ctx, query, iter.ID, iter.RunID, iter.Iteration, iter.Description).Scan(&iter.CreatedAt)
	if err != nil {
		return fmt.Errorf("create run iteration: %w", err)
	}
	return nil
}

// CreateRunIterationForActiveRun is CreateRunIteration for the holder of one attempt of a
// running or waiting run.
func (q *Queries) CreateRunIterationForActiveRun(ctx context.Context, iter *domain.RunIteration, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRunIterationForActiveRun")
	defer span.End()

	if iter.ID == "" {
		iter.ID = uuid.Must(uuid.NewV7()).String()
	}

	query := `
		WITH active_run AS (
			SELECT id FROM runs
			WHERE id = $2 AND attempt = $5 AND state IN ('running', 'waiting') AND ` + runHeldClaim("runs", 6) + `
			FOR UPDATE
		)
		INSERT INTO run_iterations (id, run_id, iteration, description)
		SELECT $1, id, $3, $4
		FROM active_run
		RETURNING created_at`

	err := q.db.QueryRow(ctx, query, iter.ID, iter.RunID, iter.Iteration, iter.Description, attempt, runClaimParam(ctx, iter.RunID)).Scan(&iter.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: run %s is not active for attempt %d", ErrRunConflict, iter.RunID, attempt)
		}
		return fmt.Errorf("create active run iteration: %w", err)
	}
	return nil
}
