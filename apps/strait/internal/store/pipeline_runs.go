package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// cronFireRunIndex is the unique index on the fire key of cron pipeline runs.
const cronFireRunIndex = "idx_pipeline_runs_cron_fire_key"

// chainSourceRunIndex is the unique index on the source run of the pipeline runs that a job chain
// starts.
const chainSourceRunIndex = "idx_pipeline_runs_chain_source"

//nolint:cyclop,gocognit,gocyclo,maintidx // One insert with the defaults and encodings of its columns.
func (q *Queries) CreatePipelineRun(ctx context.Context, run *domain.PipelineRun) error {
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineRun")
	defer span.End()

	if run.ID == "" {
		run.ID = uuid.Must(uuid.NewV7()).String()
	}
	if run.Status == "" {
		run.Status = domain.WfStatusRunning
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = domain.TriggerManual
	}
	if run.PipelineVersion == 0 {
		run.PipelineVersion = 1
	}
	if run.PipelineSnapshotID != "" {
		var snapshotExists bool
		if err := q.db.QueryRow(
			ctx,
			`SELECT EXISTS (SELECT 1 FROM pipeline_snapshots WHERE id = $1)`,
			run.PipelineSnapshotID,
		).Scan(&snapshotExists); err != nil {
			return fmt.Errorf("create pipeline run: verify pipeline snapshot %q: %w", run.PipelineSnapshotID, err)
		}
		if !snapshotExists {
			return fmt.Errorf("create pipeline run: pipeline snapshot %q not found", run.PipelineSnapshotID)
		}
	}

	tagsJSON := []byte("{}")
	if len(run.Tags) > 0 {
		var marshalErr error
		tagsJSON, marshalErr = json.Marshal(run.Tags)
		if marshalErr != nil {
			return fmt.Errorf("create pipeline run: marshal tags: %w", marshalErr)
		}
	}

	var traceContextJSON []byte
	if len(run.TraceContext) > 0 {
		var marshalErr error
		traceContextJSON, marshalErr = json.Marshal(run.TraceContext)
		if marshalErr != nil {
			return fmt.Errorf("create pipeline run: marshal trace_context: %w", marshalErr)
		}
	}

	query := `
		WITH created AS (
			INSERT INTO pipeline_runs (
				id, pipeline_id, project_id, status, triggered_by, payload,
				pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
				retry_of_run_id, parent_pipeline_run_id, parent_step_run_id,
				tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id,
				expected_completion_at, environment_id, undo_on_failure, waits_for_undo_of
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
				$16::jsonb, $17, $18, $19::jsonb, $20, $21,
				COALESCE(
					(SELECT w.environment_id FROM pipelines w WHERE w.id = $2),
					NULLIF($22::text, '')::uuid,
					(SELECT p.environment_id FROM pipeline_runs p WHERE p.id = $14)),
				$23, $24)
			RETURNING id, project_id, environment_id, expires_at, started_at, waits_for_undo_of, created_at
		),
		timer AS (` + timerInsert(`SELECT 'pipeline_timeout', id::text, project_id, environment_id, expires_at
			FROM created WHERE expires_at IS NOT NULL AND (waits_for_undo_of IS NULL OR started_at IS NOT NULL)`) + `)
		SELECT created_at FROM created`

	err := q.db.QueryRow(
		ctx,
		query,
		run.ID,
		run.PipelineID,
		run.ProjectID,
		run.Status,
		run.TriggeredBy,
		dbscan.NilIfEmptyRawMessage(run.Payload),
		run.PipelineVersion,
		run.MaxParallelSteps,
		dbscan.NilIfEmptyString(run.Error),
		run.StartedAt,
		run.FinishedAt,
		run.ExpiresAt,
		dbscan.NilIfEmptyString(run.RetryOfRunID),
		dbscan.NilIfEmptyString(run.ParentPipelineRunID),
		dbscan.NilIfEmptyString(run.ParentStepRunID),
		tagsJSON,
		dbscan.NilIfEmptyString(run.PipelineVersionID),
		dbscan.NilIfEmptyString(run.CreatedBy),
		traceContextJSON,
		dbscan.NilIfEmptyString(run.PipelineSnapshotID),
		run.ExpectedCompletionAt,
		callerEnvironment(ctx),
		run.UndoOnFailure,
		dbscan.NilIfEmptyString(run.WaitsForUndoOf),
	).Scan(&run.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == cronFireRunIndex {
			return fmt.Errorf("create pipeline run: %w", domain.ErrCronFireAlreadyRun)
		}
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == chainSourceRunIndex {
			return fmt.Errorf("create pipeline run: %w", domain.ErrChainAlreadyStarted)
		}
		return fmt.Errorf("create pipeline run snapshot_id=%q: %w", run.PipelineSnapshotID, err)
	}

	return nil
}

// pipelineRunSelect is the columns scanPipelineRun reads.
const pipelineRunSelect = `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of
		FROM pipeline_runs`

func (q *Queries) GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRun")
	defer span.End()

	query := pipelineRunSelect + `
		WHERE id = $1`

	run, err := scanPipelineRun(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineRunNotFound
		}
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}

	return run, nil
}

func (q *Queries) GetPipelineRunWithCacheVersion(ctx context.Context, id string) (*domain.PipelineRun, int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunWithCacheVersion")
	defer span.End()

	query := `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of, cache_version
		FROM pipeline_runs
		WHERE id = $1`

	run, err := scanPipelineRunWithCacheVersion(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, ErrPipelineRunNotFound
		}
		return nil, 0, fmt.Errorf("get pipeline run with cache version: %w", err)
	}

	return run, run.CacheVersion, nil
}

func (q *Queries) ListPipelineRuns(ctx context.Context, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRuns")
	defer span.End()

	return q.listRunsOfPipeline(ctx, pipelineID, "", "", limit, cursor)
}

// ListPipelineRunsScoped lists the runs of one pipeline the scope can see,
// newest first. A pipeline of the whole project has runs in several
// environments, so an environment-bound scope filters the runs themselves.
func (q *Queries) ListPipelineRunsScoped(ctx context.Context, scope TenantScope, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs: %w", err)
	}
	return q.listRunsOfPipeline(ctx, pipelineID, projectID, environmentID, limit, cursor)
}

// listRunsOfPipeline reads the runs of a pipeline, of one project when projectID
// is not empty.
func (q *Queries) listRunsOfPipeline(ctx context.Context, pipelineID, projectID, environmentID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	args := sqlArgs{pipelineID}
	inProject := ""
	if projectID != "" {
		inProject = " AND project_id = " + args.add(projectID)
	}
	query := `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of
		FROM pipeline_runs
		WHERE pipeline_id = $1` + inProject + inEnvironment(&args, "environment_id", environmentID) +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, limit)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline runs rows: %w", err)
	}

	return runs, nil
}

// ListPipelineRunsByProjectScoped lists the pipeline runs of the project, newest first, optionally
// of one status. A soft-deleted project lists none.
func (q *Queries) ListPipelineRunsByProjectScoped(ctx context.Context, scope TenantScope, status *domain.PipelineRunStatus, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by project: %w", err)
	}

	baseQuery := `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of
		FROM pipeline_runs
		WHERE project_id = $1 AND ` + liveProject("$1")

	args := sqlArgs{projectID}
	baseQuery += inEnvironment(&args, "environment_id", environmentID)

	if status != nil {
		baseQuery += " AND status = " + args.add(*status)
	}

	baseQuery += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	baseQuery += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, baseQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by project: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, 16)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline runs by project scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline runs by project rows: %w", err)
	}

	return runs, nil
}

func (q *Queries) DeletePipelineRunsFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeletePipelineRunsFinishedBefore")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}

	query := `
		WITH doomed AS (
			SELECT id
			FROM pipeline_runs
			WHERE status IN ('completed', 'failed', 'timed_out', 'canceled')
			  AND undo_state IS DISTINCT FROM 'running'
			  AND finished_at IS NOT NULL
			  AND finished_at < $1
			ORDER BY finished_at ASC
			LIMIT $2
		)
		DELETE FROM pipeline_runs wr
		USING doomed
		WHERE wr.id = doomed.id`

	tag, err := q.db.Exec(ctx, query, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old pipeline runs: %w", err)
	}

	return tag.RowsAffected(), nil
}

func (q *Queries) UpdatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipelineRunStatus")
	defer span.End()

	return q.updatePipelineRunStatus(ctx, id, from, to, fields, "")
}

// UpdatePipelineRunStatusScoped is UpdatePipelineRunStatus for a pipeline run of the project. A run
// outside the project is ErrPipelineRunNotFound.
func (q *Queries) UpdatePipelineRunStatusScoped(ctx context.Context, scope ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipelineRunStatusScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update pipeline run status: %w", err)
	}
	return q.updatePipelineRunStatus(ctx, id, from, to, fields, projectID)
}

// updatePipelineRunStatus moves a pipeline run. A projectID holds the move to that live project,
// in the statement itself; "" is the engine's own call by id.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // One fenced move and the reasons it can match no row.
func (q *Queries) updatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any, projectID string) error {
	if err := domain.ValidatePipelineTransition(from, to); err != nil {
		return fmt.Errorf("invalid pipeline status transition: %w", err)
	}

	//nolint:goconst // SEC-066 reads the allowlist keys as literals.
	allowedColumns := map[string]struct{}{
		"triggered_by":           {},
		"payload":                {},
		"error":                  {},
		"started_at":             {},
		"finished_at":            {},
		"expires_at":             {},
		"expected_completion_at": {},
		"failure_reason":         {},
	}

	setClauses := []string{setStatusClause}
	args := []any{to, id, from}
	param := 4

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if _, ok := allowedColumns[key]; !ok {
			return &domain.FieldError{Field: key}
		}

		value := fields[key]
		if raw, ok := value.(json.RawMessage); ok {
			value = dbscan.NilIfEmptyRawMessage(raw)
		}
		if key == fieldError {
			if text, ok := value.(string); ok {
				value = dbscan.NilIfEmptyString(text)
			}
		}

		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", key, param))
		args = append(args, value)
		param++
	}

	within, probeArgs := "", []any{id}
	if projectID != "" {
		args = append(args, projectID)
		placeholder := "$" + strconv.Itoa(param)
		within = " AND project_id = " + placeholder + " AND " + liveProject(placeholder)
		probeArgs = append(probeArgs, projectID)
	}
	query := "UPDATE pipeline_runs SET " + strings.Join(setClauses, ", ") + " WHERE id = $2 AND status = $3" + within

	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update pipeline run status: %w", err)
	}

	if tag.RowsAffected() == 0 {
		var currentStatus domain.PipelineRunStatus
		probe := "SELECT status FROM pipeline_runs WHERE id = $1"
		if projectID != "" {
			probe += " AND project_id = $2 AND " + liveProject("$2")
		}
		err := q.db.QueryRow(ctx, probe, probeArgs...).Scan(&currentStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrPipelineRunNotFound
			}
			return fmt.Errorf("checking current pipeline status: %w", err)
		}
		if currentStatus == to {
			return nil // idempotent: already in target state
		}
		return fmt.Errorf("%w: id %s from %s", ErrPipelineRunStatusConflict, id, from)
	}

	return nil
}

// PipelineRunHeld is a pipeline run the caller holds the lock of, with the status it read.
type PipelineRunHeld struct {
	ID     string
	Status domain.PipelineRunStatus
}

// CompleteFinishedPipelineRuns completes the pipeline runs of the project that have nothing left to
// do, in one statement however many there are, and returns their ids. A run is completed when it is
// still in the status given, no step of it is open and none failed, and it is not the child of
// another run, so the answer to "did this step end its pipeline" needs no read of its own. A run
// that is not in the result is left as it was: the caller decides it the way it would a single run,
// with the failure policy of its steps and its parent.
func (q *Queries) CompleteFinishedPipelineRuns(ctx context.Context, scope ProjectScope, runs []PipelineRunHeld, finishedAt time.Time) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteFinishedPipelineRuns")
	defer span.End()

	if len(runs) == 0 {
		return nil, nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	ids := make([]string, len(runs))
	statuses := make([]string, len(runs))
	for i, run := range runs {
		if err := domain.ValidatePipelineTransition(run.Status, domain.WfStatusCompleted); err != nil {
			return nil, fmt.Errorf("invalid pipeline status transition: %w", err)
		}
		ids[i], statuses[i] = run.ID, string(run.Status)
	}
	rows, err := q.db.Query(ctx, `
		WITH held AS (
			SELECT * FROM unnest($1::uuid[], $2::text[]) AS h(id, status)
		)
		UPDATE pipeline_runs w
		SET status = 'completed', finished_at = $3
		FROM held h
		WHERE w.id = h.id AND w.status = h.status
		  AND w.project_id = $4 AND `+liveProject("$4")+`
		  AND w.parent_pipeline_run_id IS NULL
		  AND NOT EXISTS (
			SELECT 1 FROM pipeline_step_runs s
			WHERE s.pipeline_run_id = w.id AND s.status NOT IN ('completed', 'skipped', 'canceled'))
		RETURNING w.id`, ids, statuses, finishedAt, projectID)
	if err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	defer rows.Close()
	completed := make([]string, 0, len(runs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan completed pipeline run: %w", err)
		}
		completed = append(completed, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("complete finished pipeline runs: %w", err)
	}
	return completed, nil
}

// GetPipelineRunsByParent returns all child pipeline runs for a given parent pipeline run.
func (q *Queries) GetPipelineRunsByParent(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunsByParent")
	defer span.End()

	return q.getPipelineRunsByParent(ctx, parentPipelineRunID, "")
}

// GetPipelineRunsByParentScoped is GetPipelineRunsByParent for child runs of the project.
func (q *Queries) GetPipelineRunsByParentScoped(ctx context.Context, scope ProjectScope, parentPipelineRunID string) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunsByParentScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent: %w", err)
	}
	return q.getPipelineRunsByParent(ctx, parentPipelineRunID, projectID)
}

// getPipelineRunsByParent lists the child runs of a pipeline run. A projectID holds them to that
// project.
func (q *Queries) getPipelineRunsByParent(ctx context.Context, parentPipelineRunID, projectID string) ([]domain.PipelineRun, error) {
	args := sqlArgs{parentPipelineRunID}
	query := pipelineRunSelect + `
		WHERE parent_pipeline_run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}
	query += `
		ORDER BY created_at ASC
		LIMIT 10000`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, 8)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get pipeline runs by parent scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pipeline runs by parent rows: %w", err)
	}

	return runs, nil
}

func scanPipelineRun(scanner scanTarget) (*domain.PipelineRun, error) {
	return scanPipelineRunFields(scanner, false)
}

func scanPipelineRunWithCacheVersion(scanner scanTarget) (*domain.PipelineRun, error) {
	return scanPipelineRunFields(scanner, true)
}

//nolint:maintidx // One variable and one destination per column of the row.
func scanPipelineRunFields(scanner scanTarget, includeCacheVersion bool) (*domain.PipelineRun, error) {
	var run domain.PipelineRun
	var payload []byte
	var tagsJSON []byte
	var runError *string
	var startedAt *time.Time
	var finishedAt *time.Time
	var expiresAt *time.Time
	var retryOfRunID *string
	var parentPipelineRunID *string
	var parentStepRunID *string
	var pipelineVersionID *string
	var createdBy *string
	var traceContextJSON []byte
	var pipelineSnapshotID *string
	var expectedCompletionAt *time.Time
	var undoState *domain.UndoState
	var waitsForUndoOf *string
	dest := []any{
		&run.ID,
		&run.PipelineID,
		&run.ProjectID,
		&run.Status,
		&run.TriggeredBy,
		&payload,
		&run.PipelineVersion,
		&run.MaxParallelSteps,
		&runError,
		&startedAt,
		&finishedAt,
		&expiresAt,
		&retryOfRunID,
		&parentPipelineRunID,
		&parentStepRunID,
		&run.CreatedAt,
		&tagsJSON,
		&pipelineVersionID,
		&createdBy,
		&traceContextJSON,
		&pipelineSnapshotID,
		&expectedCompletionAt,
		&run.EnvironmentID,
		&undoState,
		&run.FailureReason,
		&run.UndoOnFailure,
		&waitsForUndoOf,
	}
	if includeCacheVersion {
		dest = append(dest, &run.CacheVersion)
	}

	err := scanner.Scan(dest...)
	if err != nil {
		return nil, err
	}

	run.Payload = payload
	run.Error = lo.FromPtr(runError)
	run.RetryOfRunID = lo.FromPtr(retryOfRunID)
	run.ParentPipelineRunID = lo.FromPtr(parentPipelineRunID)
	run.ParentStepRunID = lo.FromPtr(parentStepRunID)
	run.StartedAt = startedAt
	run.FinishedAt = finishedAt
	run.ExpiresAt = expiresAt
	if len(tagsJSON) > 0 && string(tagsJSON) != "{}" {
		if err := json.Unmarshal(tagsJSON, &run.Tags); err != nil {
			return nil, err
		}
	}
	run.PipelineVersionID = lo.FromPtr(pipelineVersionID)
	run.CreatedBy = lo.FromPtr(createdBy)
	if len(traceContextJSON) > 0 && string(traceContextJSON) != "{}" {
		if err := json.Unmarshal(traceContextJSON, &run.TraceContext); err != nil {
			return nil, err
		}
	}
	run.PipelineSnapshotID = lo.FromPtr(pipelineSnapshotID)
	run.ExpectedCompletionAt = expectedCompletionAt
	run.UndoState = lo.FromPtr(undoState)
	run.WaitsForUndoOf = lo.FromPtr(waitsForUndoOf)

	return &run, nil
}

// CreatePipelineRunBootstrap writes a running pipeline run and its step runs in
// one transaction. With maxRunning above 0 it refuses the run with
// domain.ErrPipelineRunLimit when the pipeline already has that many running:
// the count and the insert are made under one lock, so two callers cannot both
// take the last place. A run that waits for an undo is stored without a start
// time, and StartRunsHeldByUndo starts it.
//
//nolint:gocognit // One transaction: the run limit, the run and its step runs.
func (q *Queries) CreatePipelineRunBootstrap(ctx context.Context, run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, startedAt time.Time, maxRunning int) error {
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineRunBootstrap")
	defer span.End()

	run.Status, run.StartedAt = domain.WfStatusRunning, &startedAt
	if run.WaitsForUndoOf != "" {
		run.StartedAt = nil
	}
	_, ok := q.db.(TxBeginner)
	if !ok {
		if maxRunning > 0 {
			return noTxSupportError("create pipeline run with a run limit")
		}
		if err := q.CreatePipelineRun(ctx, run); err != nil {
			return err
		}
		for i := range stepRuns {
			sr := stepRuns[i]
			if err := q.CreatePipelineStepRun(ctx, &sr); err != nil {
				return err
			}
		}
		return nil
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		if maxRunning > 0 {
			if err := txQ.takePipelineRunPlace(ctx, run, maxRunning); err != nil {
				return err
			}
		}
		if err := txQ.CreatePipelineRun(ctx, run); err != nil {
			return fmt.Errorf("create pipeline run bootstrap: %w", err)
		}
		for i := range stepRuns {
			sr := stepRuns[i]
			if err := txQ.CreatePipelineStepRun(ctx, &sr); err != nil {
				return fmt.Errorf("create pipeline step run bootstrap %s: %w", sr.StepRef, err)
			}
		}
		return nil
	})
}

// takePipelineRunPlace holds the pipeline's run-limit lock until the
// transaction ends and refuses run when maxRunning runs are running.
func (q *Queries) takePipelineRunPlace(ctx context.Context, run *domain.PipelineRun, maxRunning int) error {
	scope, err := NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	running, err := q.lockRunningPipelineRuns(ctx, scope, run.PipelineID)
	if err != nil {
		return err
	}
	if running >= maxRunning {
		return domain.PipelineRunLimitReached(run.PipelineID, maxRunning)
	}
	return nil
}

// lockRunningPipelineRuns takes the pipeline's run-limit lock for the rest of the
// transaction and returns how many of its runs are running. The count is a
// statement after the lock, so it sees the run of whoever held the lock before.
func (q *Queries) lockRunningPipelineRuns(ctx context.Context, scope ProjectScope, pipelineID string) (int, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("lock pipeline run limit: %w", err)
	}
	if err := q.lockRunLimits(ctx, []string{pipelineID}); err != nil {
		return 0, err
	}
	var running int
	if err := q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM pipeline_runs WHERE project_id = $1 AND pipeline_id = $2 AND status = 'running'`,
		projectID, pipelineID,
	).Scan(&running); err != nil {
		return 0, fmt.Errorf("count running pipeline runs: %w", err)
	}
	return running, nil
}

// LockPipelineRunLimits takes the run limit locks of the pipelines until the
// transaction ends, in the order given. A caller that starts runs of several
// pipelines in one transaction takes them all with it first, so that every such
// caller takes them in one order (specs/bulk-replay).
func (q *Queries) LockPipelineRunLimits(ctx context.Context, scope ProjectScope, pipelineIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPipelineRunLimits")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	return q.lockRunLimits(ctx, pipelineIDs)
}

func (q *Queries) lockRunLimits(ctx context.Context, pipelineIDs []string) error {
	if _, err := q.db.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended('pipeline-run-limit:' || w.id, 0)) FROM unnest($1::text[]) AS w(id)`,
		pipelineIDs); err != nil {
		return fmt.Errorf("lock pipeline run limit: %w", err)
	}
	return nil
}

func (q *Queries) ListStalledPipelineRuns(ctx context.Context, threshold time.Duration) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStalledPipelineRuns")
	defer span.End()

	query := `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of
		FROM pipeline_runs wr
		WHERE wr.status = 'running'
		  AND wr.started_at IS NOT NULL
		  AND wr.started_at < NOW() - ($1::interval)
		  AND NOT EXISTS (
			SELECT 1 FROM pipeline_step_runs sr
			WHERE sr.pipeline_run_id = wr.id
			  AND sr.status = 'running'
		  )
		ORDER BY wr.started_at ASC
		LIMIT 200`

	interval := fmt.Sprintf("%f seconds", threshold.Seconds())
	rows, err := q.db.Query(ctx, query, interval)
	if err != nil {
		return nil, fmt.Errorf("list stalled pipeline runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.PipelineRun, 0, 16)
	for rows.Next() {
		run, scanErr := scanPipelineRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list stalled pipeline runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list stalled pipeline runs rows: %w", err)
	}
	return runs, nil
}

// ListPipelineRunsByTagScoped lists the pipeline runs of the project that carry the tag, newest
// first. An empty tagValue matches any value of the key.
func (q *Queries) ListPipelineRunsByTagScoped(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunsByTagScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline runs by tag: %w", err)
	}

	query := `
		SELECT id, pipeline_id, project_id, status, triggered_by, payload,
		       pipeline_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_at, tags, pipeline_version_id, created_by, trace_context, pipeline_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), undo_state, failure_reason, undo_on_failure, waits_for_undo_of
		FROM pipeline_runs
		WHERE project_id = $1 AND ` + liveProject("$1")
	return listTagged(ctx, q.db, taggedQuery[domain.PipelineRun]{
		op: "list pipeline runs by tag", query: query, scan: scanPipelineRun, environmentID: environmentID,
	}, sqlArgs{projectID, tagKey}, tagValue, limit, cursor)
}

// CountActivePipelineRunsByVersion returns the number of non-terminal pipeline runs for a specific version.
func (q *Queries) CountActivePipelineRunsByVersion(ctx context.Context, pipelineID, versionID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActivePipelineRunsByVersion")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pipeline_runs
		WHERE pipeline_id = $1
		  AND pipeline_version_id = $2
		  AND status IN ('running', 'paused')
	`, pipelineID, versionID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active pipeline runs by version: %w", err)
	}
	return count, nil
}

// ActiveVersion represents a pipeline version with active run counts.
type ActiveVersion struct {
	VersionID string `json:"version_id"`
	Version   int    `json:"version"`
	Running   int    `json:"running"`
	Paused    int    `json:"paused"`
	Total     int    `json:"total"`
}

// ListActivePipelineVersions groups active pipeline runs by version with status counts.
func (q *Queries) ListActivePipelineVersions(ctx context.Context, pipelineID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActivePipelineVersions")
	defer span.End()

	return q.listActivePipelineVersions(ctx, pipelineID, "")
}

// ListActivePipelineVersionsScoped is ListActivePipelineVersions for the runs of a pipeline of the
// project.
func (q *Queries) ListActivePipelineVersionsScoped(ctx context.Context, scope ProjectScope, pipelineID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActivePipelineVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list active pipeline versions: %w", err)
	}
	return q.listActivePipelineVersions(ctx, pipelineID, projectID)
}

// listActivePipelineVersions groups the active runs of a pipeline by version. A projectID holds the
// runs to that project.
func (q *Queries) listActivePipelineVersions(ctx context.Context, pipelineID, projectID string) ([]ActiveVersion, error) {
	within := ""
	args := []any{pipelineID}
	if projectID != "" {
		within = " AND project_id = $2 AND " + liveProject("$2")
		args = append(args, projectID)
	}
	rows, err := q.db.Query(ctx, `
		SELECT
			COALESCE(pipeline_version_id, ''),
			pipeline_version,
			COUNT(*) FILTER (WHERE status = 'running') AS running,
			COUNT(*) FILTER (WHERE status = 'paused') AS paused,
			COUNT(*) AS total
		FROM pipeline_runs
		WHERE pipeline_id = $1
		  AND status IN ('running', 'paused')`+within+`
		GROUP BY pipeline_version_id, pipeline_version
		ORDER BY pipeline_version DESC
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("list active pipeline versions: %w", err)
	}
	defer rows.Close()

	var versions []ActiveVersion
	for rows.Next() {
		var v ActiveVersion
		if err := rows.Scan(&v.VersionID, &v.Version, &v.Running, &v.Paused, &v.Total); err != nil {
			return nil, fmt.Errorf("list active pipeline versions scan: %w", err)
		}
		versions = append(versions, v)
	}
	return versions, rows.Err()
}
