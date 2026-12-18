package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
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
	if err := q.db.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1 AND kind <> 'pipeline'`, id).Scan(&status); err != nil {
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
	// Kind is the kind of the run. The SDK plane keeps a workflow run to the routes of the workflow protocol.
	Kind domain.RunKind
}

// GetRunTokenState returns what a run token is checked against, or ErrRunNotFound.
func (q *Queries) GetRunTokenState(ctx context.Context, id string) (RunTokenState, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunTokenState")
	defer span.End()

	var run RunTokenState
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err := q.db.QueryRow(ctx, `SELECT state, attempt, ready_generation, project_id, kind FROM runs WHERE id = $1`, id).
		Scan(&run.State, &run.Attempt, &run.ClaimGeneration, &run.ProjectID, &run.Kind)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RunTokenState{}, ErrRunNotFound
		}
		return RunTokenState{}, fmt.Errorf("get run token state: %w", err)
	}
	return run, nil
}

// GetRunEnvironmentID returns the environment a run of the scope's project was
// created in, "" for one in no environment.
func (q *Queries) GetRunEnvironmentID(ctx context.Context, scope ProjectScope, runID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunEnvironmentID")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("get run environment: %w", err)
	}
	var environmentID string
	// run-kinds: all. The environment of a run is the same fact for each kind.
	err = q.db.QueryRow(ctx, `SELECT COALESCE(environment_id::text, '') FROM runs
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), runID, projectID).Scan(&environmentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrRunNotFound
	}
	if err != nil {
		return "", fmt.Errorf("get run environment: %w", err)
	}
	return environmentID, nil
}

// EnsureRunActiveForAttempt returns ErrRunConflict unless the run is running or waiting on the
// given attempt.
func (q *Queries) EnsureRunActiveForAttempt(ctx context.Context, scope ProjectScope, id string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureRunActiveForAttempt")
	defer span.End()

	return q.requireRunHeld(ctx, scope, id, "", attempt)
}

// GetRun returns one run, or ErrRunNotFound. A pipeline run is not one: it is read as a
// domain.PipelineRun.
func (q *Queries) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRun")
	defer span.End()

	query := `SELECT ` + runSelectColumns() + `, now() FROM runs r WHERE r.id = $1 AND r.kind <> 'pipeline'`
	run, err := dbscan.ScanRunWithClock(q.db.QueryRow(ctx, query, id))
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

	query := `SELECT ` + runSelectColumns() + `, ` + runCacheVersionColumn + ` FROM runs r WHERE r.id = $1 AND r.kind <> 'pipeline'`
	run, err := dbscan.ScanRunWithCacheVersion(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, ErrRunNotFound
		}
		return nil, 0, fmt.Errorf("get run: %w", err)
	}
	return run, run.CacheVersion, nil
}

// FindRecentRunByPayload returns the newest run of the job with the same payload created since
// the given time, or nil. Only a run of the environment the job is in counts: a trigger is
// deduplicated within its environment, so a job that moved does not answer with a run it left.
func (q *Queries) FindRecentRunByPayload(ctx context.Context, jobID string, payload json.RawMessage, since time.Time) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FindRecentRunByPayload")
	defer span.End()

	// run-kinds: job. The statement names the job.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r
		WHERE r.definition_id = $1
		  AND r.payload = $2::jsonb
		  AND r.created_at >= $3
		  AND r.environment_id IS NOT DISTINCT FROM (SELECT j.environment_id FROM jobs j WHERE j.id = $1)
		ORDER BY r.created_at DESC
		LIMIT 1`

	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, query, jobID, dbscan.NilIfEmptyRawMessage(payload), since))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("find recent run by payload: %w", err)
	}
	return run, nil
}

// GetRecentRunByPayloadHash is FindRecentRunByPayload for a payload in object storage. Runs are compared
// by the hex SHA-256 of the stored bytes.
func (q *Queries) GetRecentRunByPayloadHash(ctx context.Context, scope ProjectScope, jobID, sha256 string, since time.Time) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRecentRunByPayloadHash")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("find recent run by payload hash: %w", err)
	}
	// run-kinds: job. The statement names the job.
	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, `SELECT `+runSelectColumns()+`
		FROM runs r
		WHERE r.definition_id = $1 AND r.project_id = $2
		  AND r.payload_ref->>'sha256' = $3
		  AND r.created_at >= $4
		  AND r.environment_id IS NOT DISTINCT FROM (SELECT j.environment_id FROM jobs j WHERE j.id = $1)
		ORDER BY r.created_at DESC
		LIMIT 1`, jobID, projectID, sha256, since))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
	}
	if err != nil {
		return nil, fmt.Errorf("find recent run by payload hash: %w", err)
	}
	return run, nil
}

// run-kinds: job. The statement names the job.
const countRunsForJobSinceSQL = `SELECT count(*) FROM runs WHERE definition_id = $1 AND created_at >= $2`

// CountRunsForJobSince counts the runs of a job created since the given time.
func (q *Queries) CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunsForJobSince")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, countRunsForJobSinceSQL, jobID, since).Scan(&count)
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
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs
		WHERE definition_id = $1 AND index_state IN `+runUnfinishedIndexStates,
		jobID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active runs for job: %w", err)
	}
	return count, nil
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
func (q *Queries) SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error) {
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

	// run-kinds: job. The statement names the job.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.definition_id = $1
		ORDER BY r.created_at DESC LIMIT $2 OFFSET $3`
	return q.queryRuns(ctx, "list runs by job", query, jobID, limit, offset)
}

// RunListFilter is the optional part of a project's run list: each zero field filters nothing.
// Limit and Cursor page the result, newest first. The environment of a scope narrows the list on
// its own and is not a field here.
type RunListFilter struct {
	Status          *domain.RunStateName
	Statuses        []domain.RunStateName
	TagKey          string
	TagValue        string
	MetadataKey     *string
	MetadataValue   *string
	TriggeredBy     *string
	BatchID         *string
	JobID           *string
	PayloadContains json.RawMessage
	ExecutionMode   *domain.ExecutionMode
	FailureReason   *domain.FailureReason
	Limit           int
	Cursor          *domain.PageCursor

	environmentID string
}

// conditions returns the WHERE terms of the filter over runs r. project is the placeholder of the
// project the list is of. No pipeline run and no hidden run is listed, whatever the filter names.
func (f RunListFilter) conditions(args *sqlArgs, project string) (where []string) {
	where = append(where, "r.kind <> 'pipeline'", visibleRun)
	if term := f.stateTerm(args, project); term != "" {
		where = append(where, term)
	}
	if f.TagKey != "" {
		where = append(where, jsonKeyTerm(args, "r.tags", f.TagKey, lo.EmptyableToPtr(f.TagValue)))
	}
	if f.environmentID != "" {
		// The run's own environment, not the job's: a run stays where it was created when its
		// job moves.
		where = append(where, "r.environment_id = "+args.add(f.environmentID))
	}
	if f.MetadataKey != nil {
		where = append(where, jsonKeyTerm(args, "r.metadata", *f.MetadataKey, f.MetadataValue))
	}
	if f.TriggeredBy != nil {
		where = append(where, "r.triggered_by = "+args.add(*f.TriggeredBy))
	}
	if f.BatchID != nil {
		where = append(where, "r.batch_id = "+args.add(*f.BatchID))
	}
	if f.JobID != nil {
		// Matches idx_runs_definition_created (definition_id, created_at DESC); the project
		// term stays in the query, so another project's job id lists nothing.
		where = append(where, "r.definition_id = "+args.add(*f.JobID))
	}
	if len(f.PayloadContains) > 0 {
		where = append(where, "r.payload @> "+args.add(f.PayloadContains)+"::jsonb")
	}
	if f.ExecutionMode != nil {
		where = append(where, "r.dispatch_mode = "+args.add(string(*f.ExecutionMode)))
	}
	if f.FailureReason != nil {
		where = append(where, "r.failure_reason = "+args.add(*f.FailureReason))
	}
	return where
}

// states returns the states the filter names, none when it filters on no state.
func (f RunListFilter) states() []domain.RunStateName {
	if f.Status != nil {
		return []domain.RunStateName{*f.Status}
	}
	return lo.Uniq(f.Statuses)
}

// splitRunning returns the filter as the filters whose lists together make its list, each run in one
// of them. The index finds running runs only among the queued ones too, so a filter that names
// running and not queued would read the whole backlog: its running runs are listed on their own,
// from the slots.
func (f RunListFilter) splitRunning() []RunListFilter {
	states := f.states()
	if len(states) < 2 || !slices.Contains(states, domain.RunStateRunning) || slices.Contains(states, domain.RunStateQueued) {
		return []RunListFilter{f}
	}
	running, rest := f, f
	running.Statuses = []domain.RunStateName{domain.RunStateRunning}
	rest.Statuses = lo.Without(states, domain.RunStateRunning)
	return []RunListFilter{running, rest}
}

// stateTerm filters on the one state or the several the filter names, if any. project is the
// placeholder of the project the list is of.
func (f RunListFilter) stateTerm(args *sqlArgs, project string) string {
	states := f.states()
	switch {
	case len(states) == 0:
		return ""
	case len(states) == 1 && states[0] == domain.RunStateRunning:
		return "r.state = 'running' AND r.id IN (SELECT s.run_id FROM " + projectSlots("= "+project) + ")"
	case len(states) == 1:
		return "r.state = " + args.add(string(states[0])) + " AND r.index_state = " + args.add(runIndexState(states[0]))
	}
	names := lo.Map(states, func(s domain.RunStateName, _ int) string { return string(s) })
	indexStates := lo.Uniq(lo.Map(states, func(s domain.RunStateName, _ int) string { return runIndexState(s) }))
	return "r.state = ANY(" + args.add(names) + ") AND r.index_state = ANY(" + args.add(indexStates) + ")"
}

// runIndexState is the index_state of a run in state s, as the generated column computes it.
func runIndexState(s domain.RunStateName) string {
	if s == domain.RunStateQueued || s == domain.RunStateRunning {
		return "active"
	}
	return string(s)
}

// jsonKeyTerm matches the rows whose jsonb column has key, with the given value
// when there is one. column is a column of the caller's own statement.
func jsonKeyTerm(args *sqlArgs, column, key string, value *string) string {
	if value == nil {
		return column + " ? " + args.add(key)
	}
	keyArg := args.add(key)
	return column + " ->> " + keyArg + " = " + args.add(*value)
}

// listRuns pages a project's runs as summaries, newest first.
func (q *Queries) listRuns(ctx context.Context, op, projectID string, filter RunListFilter) ([]domain.JobRun, error) {
	args := sqlArgs{projectID}
	filters := filter.splitRunning()
	pages := lo.Map(filters, func(f RunListFilter, _ int) string {
		where := append([]string{"r.project_id = $1", liveProject("$1")}, f.conditions(&args, "$1")...)
		// run-kinds: job, workflow, agent, external. RunListFilter.conditions leaves out a pipeline run.
		return `SELECT ` + runSummaryColumns() + ` FROM runs r` +
			` WHERE ` + strings.Join(where, " AND ") +
			keysetAfter(&args, f.Cursor, "r.created_at", "r.id", newestFirst) +
			keysetOrder("r.created_at", "r.id", newestFirst) + ` LIMIT ` + args.add(f.Limit)
	})
	query := pages[0]
	if len(pages) > 1 {
		query = `SELECT r.* FROM ((` + strings.Join(pages, ") UNION ALL (") + `)) r` +
			keysetOrder("r.created_at", "r.id", newestFirst) + ` LIMIT ` + args.add(filter.Limit)
	}
	return q.queryRuns(ctx, op, query, args...)
}

// ListRunsByProjectScoped lists the runs of the project, newest first, narrowed by the filter. A
// scope that names an environment lists only the runs of that environment, and a soft-deleted
// project lists none.
func (q *Queries) ListRunsByProjectScoped(ctx context.Context, scope TenantScope, filter RunListFilter) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list runs by project: %w", err)
	}
	filter.environmentID = environmentID
	return q.listRuns(ctx, "list runs by project", projectID, filter)
}

// ListStaleRuns lists running runs whose attempt stopped heartbeating for threshold, or for the
// lease its claim gave it, oldest heartbeat first. It reads the open attempts through their
// partial index and judges each by heartbeat_at, which no index covers. A workflow run is not
// listed: it has no job whose rules could judge it, and ListStaleWorkflowCalls lists it for the
// sweep of workflow calls, which keeps its pause request (specs/workflowcall). A worker-mode run is
// listed only when no worker task is open for its attempt: with an open task the worker gateway
// recovers it, and without one (the process died between the claim and the assignment) nothing
// else would. Each run carries its claim generation, so the caller can fence its writes on the
// claim it judged stale.
func (q *Queries) ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStaleRuns")
	defer span.End()

	// state-ok: the open attempts are read through their own partial index, and each names its run.
	query := `/* action=reaper */ SELECT ` + RunColumns("r", "a.heartbeat_at") + `, r.ready_generation
		FROM runs r
		JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
		WHERE r.state = 'running' AND r.kind <> 'workflow'
		  AND (a.heartbeat_at < now() - $1::interval OR a.heartbeat_at < now() - a.lease_duration)
		  AND (r.dispatch_mode <> 'worker' OR NOT EXISTS (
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

	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.state = 'scheduled' AND r.index_state = 'scheduled' AND r.scheduled_at <= now()
		ORDER BY r.scheduled_at LIMIT 1000`
	return q.queryRuns(ctx, "list due runs", query)
}

// ListExpiredRuns lists queued runs that were not started before their start deadline. The start
// window of a scheduled run begins when it is queued, so one whose release is late is not here. A
// run that has made an attempt is past it: only its run timeout limits the waits that follow.
func (q *Queries) ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListExpiredRuns")
	defer span.End()

	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `SELECT ` + runSelectColumns() + `
		FROM runs r WHERE r.state = 'queued' AND r.index_state = 'active' AND r.expires_at <= now()
		  AND ` + RunNeverStarted("r") + `
		ORDER BY r.expires_at LIMIT 1000`
	return q.queryRuns(ctx, "list expired runs", query)
}

// ListChildRunsScoped lists the children of a run as summaries, oldest first, without the hidden ones.
func (q *Queries) ListChildRunsScoped(ctx context.Context, scope TenantScope, parentRunID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListChildRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list child runs: %w", err)
	}
	args := sqlArgs{parentRunID, projectID}
	query := `SELECT ` + runSummaryColumns() + ` FROM runs r
		WHERE r.parent_run_id = $1 AND r.project_id = $2 AND r.kind <> 'pipeline' AND ` + liveProject("$2") + " AND " + visibleRun +
		inEnvironment(&args, "r.environment_id", environmentID)
	query += keysetAfter(&args, cursor, "r.created_at", "r.id", oldestFirst)
	query += keysetOrder("r.created_at", "r.id", oldestFirst) + " LIMIT " + args.add(limit)
	return q.queryRuns(ctx, "list child runs", query, args...)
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

	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	query := `
		SELECT j.id, active.runs - running.runs, j.queue_depth_alert_threshold
		FROM jobs j
		CROSS JOIN LATERAL (
			SELECT count(*) AS runs FROM runs a WHERE a.definition_id = j.id AND a.index_state = 'active'
		) active
		CROSS JOIN LATERAL (
			SELECT count(*) AS runs FROM ` + RunningRunsSQL + ` WHERE s.definition_id = j.id
		) running
		WHERE j.queue_depth_alert_threshold IS NOT NULL AND active.runs > running.runs
		  AND active.runs - running.runs >= j.queue_depth_alert_threshold`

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

// runDetailRows bounds the events and outputs read with one run.
const runDetailRows = 10000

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
	if err := q.db.QueryRow(ctx, `SELECT visible_until FROM runs WHERE id = $1 AND kind <> 'pipeline'`, runID).Scan(&visibleUntil); err != nil {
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

	events, err := q.ListEvents(ctx, runID, runDetailRows, nil)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle events: %w", err)
	}

	checkpoints, err := q.ListRunCheckpoints(ctx, runID, 1000, nil)
	if err != nil {
		return nil, fmt.Errorf("get debug bundle checkpoints: %w", err)
	}

	outputs, err := q.ListRunOutputs(ctx, runID, runDetailRows, nil)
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

// ListRunLineageScoped lists the continuation chain the run belongs to as summaries, root first, without the
// hidden runs.
// It lists only the runs of the chain that are in the scope.
func (q *Queries) ListRunLineageScoped(ctx context.Context, scope TenantScope, runID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunLineageScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list run lineage: %w", err)
	}

	// Walk backward to find the root of the lineage chain.
	rootID := runID
	for range 20 { // safety bound
		var continuationOf *string
		// run-kinds: job, workflow, agent, external. Only a run that is called continues in another.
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

	// Walk forward from root via recursive CTE. The chain is ordered by depth, and the id
	// orders the runs that continued from the same one.
	args := sqlArgs{rootID, projectID}
	inScope := " AND " + visibleRun + " AND " + liveProject("$2") + inEnvironment(&args, "r.environment_id", environmentID)
	pageStart := keysetAfterRank(&args, cursor, "(r.lineage_depth, r.id)", "r.created_at", oldestFirst, func(id string) string {
		// run-kinds: job, workflow, agent, external. The cursor names a run of the list.
		return "SELECT c.lineage_depth, c.id FROM runs c WHERE c.id = " + id
	})
	// run-kinds: job, workflow, agent, external. The list leaves out a pipeline run.
	query := `
		WITH RECURSIVE lineage AS (
			SELECT id FROM runs WHERE id = $1
			UNION ALL
			SELECT n.id FROM runs n JOIN lineage l ON n.continued_from_run_id = l.id
		)
		SELECT ` + runSummaryColumns() + `
		FROM lineage l
		JOIN runs r ON r.id = l.id
		WHERE r.project_id = $2 AND r.kind <> 'pipeline'` + inScope + pageStart + `
		ORDER BY r.lineage_depth, r.id
		LIMIT ` + args.add(limit)
	return q.queryRuns(ctx, "list run lineage", query, args...)
}

// GetRunsByIDs returns the runs that exist among ids, by id.
func (q *Queries) GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunsByIDs")
	defer span.End()
	if len(ids) == 0 {
		return nil, nil //nolint:nilnil // No ids match no runs.
	}
	runs, err := q.queryRuns(ctx, "get runs by ids",
		`SELECT `+runSelectColumns()+` FROM runs r WHERE r.id = ANY($1) AND r.kind <> 'pipeline'`, ids)
	if err != nil {
		return nil, err
	}
	result := make(map[string]*domain.JobRun, len(runs))
	for i := range runs {
		result[runs[i].ID] = &runs[i]
	}
	return result, nil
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
		iter.ID = domain.NewIDString()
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
		iter.ID = domain.NewIDString()
	}

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
