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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// cronFireRunIndex is the unique index on the fire key of cron workflow runs.
const cronFireRunIndex = "idx_workflow_runs_cron_fire_key"

// chainSourceRunIndex is the unique index on the source run of the workflow runs that a job chain
// starts.
const chainSourceRunIndex = "idx_workflow_runs_chain_source"

func (q *Queries) CreateWorkflowRun(ctx context.Context, run *domain.WorkflowRun) error {
	return q.createWorkflowRun(ctx, run, true)
}

// createWorkflowRun inserts a workflow run. verifySnapshot checks that the
// snapshot it names exists first, unless the caller already read it.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One insert with the defaults and encodings of its columns.
func (q *Queries) createWorkflowRun(ctx context.Context, run *domain.WorkflowRun, verifySnapshot bool) error {
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowRun")
	defer span.End()

	if run.ID == "" {
		run.ID = domain.NewIDString()
	}
	if run.Status == "" {
		run.Status = domain.WfStatusPending
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = domain.TriggerManual
	}
	if run.WorkflowVersion == 0 {
		run.WorkflowVersion = 1
	}
	if verifySnapshot && run.WorkflowSnapshotID != "" {
		var snapshotExists bool
		if err := q.db.QueryRow(
			ctx,
			`SELECT EXISTS (SELECT 1 FROM workflow_snapshots WHERE id = $1)`,
			run.WorkflowSnapshotID,
		).Scan(&snapshotExists); err != nil {
			return fmt.Errorf("create workflow run: verify workflow snapshot %q: %w", run.WorkflowSnapshotID, err)
		}
		if !snapshotExists {
			return fmt.Errorf("create workflow run: workflow snapshot %q not found", run.WorkflowSnapshotID)
		}
	}

	tagsJSON := []byte("{}")
	if len(run.Tags) > 0 {
		var marshalErr error
		tagsJSON, marshalErr = json.Marshal(run.Tags)
		if marshalErr != nil {
			return fmt.Errorf("create workflow run: marshal tags: %w", marshalErr)
		}
	}

	var traceContextJSON []byte
	if len(run.TraceContext) > 0 {
		var marshalErr error
		traceContextJSON, marshalErr = json.Marshal(run.TraceContext)
		if marshalErr != nil {
			return fmt.Errorf("create workflow run: marshal trace_context: %w", marshalErr)
		}
	}

	query := `
		WITH created AS (
			INSERT INTO workflow_runs (
				id, workflow_id, project_id, status, triggered_by, payload,
				workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
				retry_of_run_id, parent_workflow_run_id, parent_step_run_id,
				tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id,
				expected_completion_at, environment_id
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
				$16::jsonb, $17, $18, $19::jsonb, $20, $21,
				COALESCE(
					(SELECT w.environment_id FROM workflows w WHERE w.id = $2),
					NULLIF($22::text, '')::uuid,
					(SELECT p.environment_id FROM workflow_runs p WHERE p.id = $14)))
			RETURNING id, project_id, environment_id, expires_at, created_at
		),
		timer AS (` + timerInsert(`SELECT 'workflow_timeout', id::text, project_id, environment_id, expires_at
			FROM created WHERE expires_at IS NOT NULL`) + `)
		SELECT created_at FROM created`

	err := q.db.QueryRow(
		ctx,
		query,
		run.ID,
		run.WorkflowID,
		run.ProjectID,
		run.Status,
		run.TriggeredBy,
		dbscan.NilIfEmptyRawMessage(run.Payload),
		run.WorkflowVersion,
		run.MaxParallelSteps,
		dbscan.NilIfEmptyString(run.Error),
		run.StartedAt,
		run.FinishedAt,
		run.ExpiresAt,
		dbscan.NilIfEmptyString(run.RetryOfRunID),
		dbscan.NilIfEmptyString(run.ParentWorkflowRunID),
		dbscan.NilIfEmptyString(run.ParentStepRunID),
		tagsJSON,
		dbscan.NilIfEmptyString(run.WorkflowVersionID),
		dbscan.NilIfEmptyString(run.CreatedBy),
		traceContextJSON,
		dbscan.NilIfEmptyString(run.WorkflowSnapshotID),
		run.ExpectedCompletionAt,
		callerEnvironment(ctx),
	).Scan(&run.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == cronFireRunIndex {
			return fmt.Errorf("create workflow run: %w", domain.ErrCronFireAlreadyRun)
		}
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == chainSourceRunIndex {
			return fmt.Errorf("create workflow run: %w", domain.ErrChainAlreadyStarted)
		}
		return fmt.Errorf("create workflow run snapshot_id=%q: %w", run.WorkflowSnapshotID, err)
	}

	return nil
}

// workflowRunSelect is the columns scanWorkflowRun reads.
const workflowRunSelect = `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, '')
		FROM workflow_runs`

func (q *Queries) GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRun")
	defer span.End()

	query := workflowRunSelect + `
		WHERE id = $1`

	run, err := scanWorkflowRun(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowRunNotFound
		}
		return nil, fmt.Errorf("get workflow run: %w", err)
	}

	return run, nil
}

// GetWorkflowRunsByIDs returns the workflow runs that exist among ids, keyed by
// ID, across every project. Duplicate, empty and unknown IDs have no entry.
func (q *Queries) GetWorkflowRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.WorkflowRun, error) {
	return q.getWorkflowRunsByIDs(ctx, "store.GetWorkflowRunsByIDs", "", ids)
}

func (q *Queries) getWorkflowRunsByIDs(ctx context.Context, spanName, projectID string, ids []string) (map[string]*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, spanName)
	defer span.End()

	ids = lo.Compact(lo.Uniq(ids))
	runs := make(map[string]*domain.WorkflowRun, len(ids))
	if len(ids) == 0 {
		return runs, nil
	}
	query := workflowRunSelect + `
		WHERE id = ANY($1::uuid[])`
	args := []any{ids}
	if projectID != "" {
		query += ` AND project_id = $2 AND ` + liveProject("$2")
		args = append(args, projectID)
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get workflow runs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		run, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, fmt.Errorf("get workflow runs by ids: %w", err)
		}
		runs[run.ID] = run
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get workflow runs by ids: %w", err)
	}
	return runs, nil
}

func (q *Queries) GetWorkflowRunWithCacheVersion(ctx context.Context, id string) (*domain.WorkflowRun, int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRunWithCacheVersion")
	defer span.End()

	query := `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, ''), cache_version
		FROM workflow_runs
		WHERE id = $1`

	run, err := scanWorkflowRunWithCacheVersion(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, ErrWorkflowRunNotFound
		}
		return nil, 0, fmt.Errorf("get workflow run with cache version: %w", err)
	}

	return run, run.CacheVersion, nil
}

func (q *Queries) ListWorkflowRuns(ctx context.Context, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowRuns")
	defer span.End()

	return q.listRunsOfWorkflow(ctx, workflowID, "", "", limit, cursor)
}

// ListWorkflowRunsScoped lists the runs of one workflow the scope can see,
// newest first. A workflow of the whole project has runs in several
// environments, so an environment-bound scope filters the runs themselves.
func (q *Queries) ListWorkflowRunsScoped(ctx context.Context, scope TenantScope, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs: %w", err)
	}
	return q.listRunsOfWorkflow(ctx, workflowID, projectID, environmentID, limit, cursor)
}

// listRunsOfWorkflow reads the runs of a workflow, of one project when projectID
// is not empty.
func (q *Queries) listRunsOfWorkflow(ctx context.Context, workflowID, projectID, environmentID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error) {
	args := sqlArgs{workflowID}
	inProject := ""
	if projectID != "" {
		inProject = " AND project_id = " + args.add(projectID)
	}
	query := `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, '')
		FROM workflow_runs
		WHERE workflow_id = $1` + inProject + inEnvironment(&args, "environment_id", environmentID) +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.WorkflowRun, 0, limit)
	for rows.Next() {
		run, scanErr := scanWorkflowRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflow runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow runs rows: %w", err)
	}

	return runs, nil
}

// ListWorkflowRunsByProjectScoped lists the workflow runs of the project, newest first, optionally
// of one status. A soft-deleted project lists none.
func (q *Queries) ListWorkflowRunsByProjectScoped(ctx context.Context, scope TenantScope, status *domain.WorkflowRunStatus, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowRunsByProjectScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs by project: %w", err)
	}

	baseQuery := `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, '')
		FROM workflow_runs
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
		return nil, fmt.Errorf("list workflow runs by project: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.WorkflowRun, 0, 16)
	for rows.Next() {
		run, scanErr := scanWorkflowRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflow runs by project scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow runs by project rows: %w", err)
	}

	return runs, nil
}

func (q *Queries) DeleteWorkflowRunsFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteWorkflowRunsFinishedBefore")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}

	query := `
		WITH doomed AS (
			SELECT id
			FROM workflow_runs
			WHERE status IN ('completed', 'failed', 'timed_out', 'canceled', 'compensated', 'compensation_failed')
			  AND finished_at IS NOT NULL
			  AND finished_at < $1
			ORDER BY finished_at ASC
			LIMIT $2
		)
		DELETE FROM workflow_runs wr
		USING doomed
		WHERE wr.id = doomed.id`

	tag, err := q.db.Exec(ctx, query, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old workflow runs: %w", err)
	}

	return tag.RowsAffected(), nil
}

func (q *Queries) UpdateWorkflowRunStatus(ctx context.Context, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWorkflowRunStatus")
	defer span.End()

	return q.updateWorkflowRunStatus(ctx, id, from, to, fields, "")
}

// UpdateWorkflowRunStatusScoped is UpdateWorkflowRunStatus for a workflow run of the project. A run
// outside the project is ErrWorkflowRunNotFound.
func (q *Queries) UpdateWorkflowRunStatusScoped(ctx context.Context, scope ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWorkflowRunStatusScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update workflow run status: %w", err)
	}
	return q.updateWorkflowRunStatus(ctx, id, from, to, fields, projectID)
}

// updateWorkflowRunStatus moves a workflow run. A projectID holds the move to that live project,
// in the statement itself; "" is the engine's own call by id.
//
//nolint:cyclop,gocognit,gocyclo,maintidx,nestif // One fenced move and the reasons it can match no row.
func (q *Queries) updateWorkflowRunStatus(ctx context.Context, id string, from, to domain.WorkflowRunStatus, fields map[string]any, projectID string) error {
	if err := domain.ValidateWorkflowTransition(from, to); err != nil {
		return fmt.Errorf("invalid workflow status transition: %w", err)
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
	query := "UPDATE workflow_runs SET " + strings.Join(setClauses, ", ") + " WHERE id = $2 AND status = $3" + within

	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update workflow run status: %w", err)
	}

	if tag.RowsAffected() == 0 {
		var currentStatus domain.WorkflowRunStatus
		probe := "SELECT status FROM workflow_runs WHERE id = $1"
		if projectID != "" {
			probe += " AND project_id = $2 AND " + liveProject("$2")
		}
		err := q.db.QueryRow(ctx, probe, probeArgs...).Scan(&currentStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrWorkflowRunNotFound
			}
			return fmt.Errorf("checking current workflow status: %w", err)
		}
		if currentStatus == to {
			return nil // idempotent: already in target state
		}
		return fmt.Errorf("%w: id %s from %s", ErrWorkflowRunStatusConflict, id, from)
	}

	return nil
}

// WorkflowRunHeld is a workflow run the caller holds the lock of, with the status it read.
type WorkflowRunHeld struct {
	ID     string
	Status domain.WorkflowRunStatus
}

// CompleteFinishedWorkflowRuns completes the workflow runs of the project that have nothing left to
// do, in one statement however many there are, and returns their ids. A run is completed when it is
// still in the status given, no step of it is open and none failed, and it is not the child of
// another run, so the answer to "did this step end its workflow" needs no read of its own. A run
// that is not in the result is left as it was: the caller decides it the way it would a single run,
// with the failure policy of its steps and its parent.
func (q *Queries) CompleteFinishedWorkflowRuns(ctx context.Context, scope ProjectScope, runs []WorkflowRunHeld, finishedAt time.Time) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteFinishedWorkflowRuns")
	defer span.End()

	if len(runs) == 0 {
		return nil, nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("complete finished workflow runs: %w", err)
	}
	ids := make([]string, len(runs))
	statuses := make([]string, len(runs))
	for i, run := range runs {
		if err := domain.ValidateWorkflowTransition(run.Status, domain.WfStatusCompleted); err != nil {
			return nil, fmt.Errorf("invalid workflow status transition: %w", err)
		}
		ids[i], statuses[i] = run.ID, string(run.Status)
	}
	rows, err := q.db.Query(ctx, `
		WITH held AS (
			SELECT * FROM unnest($1::uuid[], $2::text[]) AS h(id, status)
		)
		UPDATE workflow_runs w
		SET status = 'completed', finished_at = $3
		FROM held h
		WHERE w.id = h.id AND w.status = h.status
		  AND w.project_id = $4 AND `+liveProject("$4")+`
		  AND w.parent_workflow_run_id IS NULL
		  AND NOT EXISTS (
			SELECT 1 FROM workflow_step_runs s
			WHERE s.workflow_run_id = w.id AND s.status NOT IN ('completed', 'skipped', 'canceled'))
		RETURNING w.id`, ids, statuses, finishedAt, projectID)
	if err != nil {
		return nil, fmt.Errorf("complete finished workflow runs: %w", err)
	}
	defer rows.Close()
	completed := make([]string, 0, len(runs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan completed workflow run: %w", err)
		}
		completed = append(completed, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("complete finished workflow runs: %w", err)
	}
	return completed, nil
}

// GetWorkflowRunsByParent returns all child workflow runs for a given parent workflow run.
func (q *Queries) GetWorkflowRunsByParent(ctx context.Context, parentWorkflowRunID string) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRunsByParent")
	defer span.End()

	return q.getWorkflowRunsByParent(ctx, parentWorkflowRunID, "")
}

// GetWorkflowRunsByParentScoped is GetWorkflowRunsByParent for child runs of the project.
func (q *Queries) GetWorkflowRunsByParentScoped(ctx context.Context, scope ProjectScope, parentWorkflowRunID string) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRunsByParentScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow runs by parent: %w", err)
	}
	return q.getWorkflowRunsByParent(ctx, parentWorkflowRunID, projectID)
}

// getWorkflowRunsByParent lists the child runs of a workflow run. A projectID holds them to that
// project.
func (q *Queries) getWorkflowRunsByParent(ctx context.Context, parentWorkflowRunID, projectID string) ([]domain.WorkflowRun, error) {
	args := sqlArgs{parentWorkflowRunID}
	query := workflowRunSelect + `
		WHERE parent_workflow_run_id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND project_id = " + project + " AND " + liveProject(project)
	}
	query += `
		ORDER BY created_at ASC
		LIMIT 10000`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get workflow runs by parent: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.WorkflowRun, 0, 8)
	for rows.Next() {
		run, scanErr := scanWorkflowRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get workflow runs by parent scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get workflow runs by parent rows: %w", err)
	}

	return runs, nil
}

func scanWorkflowRun(scanner scanTarget) (*domain.WorkflowRun, error) {
	return scanWorkflowRunFields(scanner, false)
}

func scanWorkflowRunWithCacheVersion(scanner scanTarget) (*domain.WorkflowRun, error) {
	return scanWorkflowRunFields(scanner, true)
}

//nolint:maintidx // One variable and one destination per column of the row.
func scanWorkflowRunFields(scanner scanTarget, includeCacheVersion bool) (*domain.WorkflowRun, error) {
	var run domain.WorkflowRun
	var payload []byte
	var tagsJSON []byte
	var runError *string
	var startedAt *time.Time
	var finishedAt *time.Time
	var expiresAt *time.Time
	var retryOfRunID *string
	var parentWorkflowRunID *string
	var parentStepRunID *string
	var workflowVersionID *string
	var createdBy *string
	var traceContextJSON []byte
	var workflowSnapshotID *string
	var expectedCompletionAt *time.Time
	dest := []any{
		&run.ID,
		&run.WorkflowID,
		&run.ProjectID,
		&run.Status,
		&run.TriggeredBy,
		&payload,
		&run.WorkflowVersion,
		&run.MaxParallelSteps,
		&runError,
		&startedAt,
		&finishedAt,
		&expiresAt,
		&retryOfRunID,
		&parentWorkflowRunID,
		&parentStepRunID,
		&run.CreatedAt,
		&tagsJSON,
		&workflowVersionID,
		&createdBy,
		&traceContextJSON,
		&workflowSnapshotID,
		&expectedCompletionAt,
		&run.EnvironmentID,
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
	run.ParentWorkflowRunID = lo.FromPtr(parentWorkflowRunID)
	run.ParentStepRunID = lo.FromPtr(parentStepRunID)
	run.StartedAt = startedAt
	run.FinishedAt = finishedAt
	run.ExpiresAt = expiresAt
	if len(tagsJSON) > 0 && string(tagsJSON) != "{}" {
		if err := json.Unmarshal(tagsJSON, &run.Tags); err != nil {
			return nil, err
		}
	}
	run.WorkflowVersionID = lo.FromPtr(workflowVersionID)
	run.CreatedBy = lo.FromPtr(createdBy)
	if len(traceContextJSON) > 0 && string(traceContextJSON) != "{}" {
		if err := json.Unmarshal(traceContextJSON, &run.TraceContext); err != nil {
			return nil, err
		}
	}
	run.WorkflowSnapshotID = lo.FromPtr(workflowSnapshotID)
	run.ExpectedCompletionAt = expectedCompletionAt

	return &run, nil
}

// CreateWorkflowRunBootstrap writes a running workflow run and its step runs in
// one transaction. With maxRunning above 0 it refuses the run with
// domain.ErrWorkflowRunLimit when the workflow already has that many running:
// the count and the insert are made under one lock, so two callers cannot both
// take the last place.
//
//nolint:cyclop,gocognit,gocyclo // One transaction: the run limit, the run and its step runs.
func (q *Queries) CreateWorkflowRunBootstrap(ctx context.Context, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error {
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowRunBootstrap")
	defer span.End()

	_, ok := q.db.(TxBeginner)
	if !ok {
		if maxRunning > 0 {
			return noTxSupportError("create workflow run with a run limit")
		}
		if err := q.CreateWorkflowRun(ctx, run); err != nil {
			return err
		}
		if err := q.UpdateWorkflowRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{fieldStartedAt: startedAt}); err != nil {
			return err
		}
		for i := range stepRuns {
			sr := stepRuns[i]
			if err := q.CreateWorkflowStepRun(ctx, &sr); err != nil {
				return err
			}
		}
		return nil
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		if maxRunning > 0 {
			if err := txQ.takeWorkflowRunPlace(ctx, run, maxRunning); err != nil {
				return err
			}
		}
		if err := txQ.CreateWorkflowRun(ctx, run); err != nil {
			return fmt.Errorf("create workflow run bootstrap: %w", err)
		}
		if err := txQ.UpdateWorkflowRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{fieldStartedAt: startedAt}); err != nil {
			return fmt.Errorf("mark workflow running bootstrap: %w", err)
		}
		for i := range stepRuns {
			sr := stepRuns[i]
			if err := txQ.CreateWorkflowStepRun(ctx, &sr); err != nil {
				return fmt.Errorf("create workflow step run bootstrap %s: %w", sr.StepRef, err)
			}
		}
		return nil
	})
}

// CreateRetryWorkflowRunBootstrap is CreateWorkflowRunBootstrap for a retry
// whose snapshot was already read, as bulk replay prepares its runs: it does
// not verify the snapshot again and writes all step runs in one statement.
//
//nolint:gocognit // one query path with per-row scanning
func (q *Queries) CreateRetryWorkflowRunBootstrap(ctx context.Context, scope ProjectScope, run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, startedAt time.Time, maxRunning int) error {
	if _, _, err := bindScope(scope); err != nil {
		return fmt.Errorf("create retry workflow run bootstrap: %w", err)
	}
	q = q.forRecord(ctx, run.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateRetryWorkflowRunBootstrap")
	defer span.End()

	if _, ok := q.db.(TxBeginner); !ok {
		if maxRunning > 0 {
			return noTxSupportError("create workflow run with a run limit")
		}
		if err := q.createWorkflowRun(ctx, run, false); err != nil {
			return err
		}
		if err := q.UpdateWorkflowRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{fieldStartedAt: startedAt}); err != nil {
			return err
		}
		return q.createWorkflowStepRunsBatched(ctx, stepRuns)
	}

	return q.withTx(ctx, func(txQ *Queries) error {
		if maxRunning > 0 {
			if err := txQ.takeWorkflowRunPlace(ctx, run, maxRunning); err != nil {
				return err
			}
		}
		if err := txQ.createWorkflowRun(ctx, run, false); err != nil {
			return fmt.Errorf("create workflow run bootstrap: %w", err)
		}
		if err := txQ.UpdateWorkflowRunStatus(ctx, run.ID, domain.WfStatusPending, domain.WfStatusRunning, map[string]any{fieldStartedAt: startedAt}); err != nil {
			return fmt.Errorf("mark workflow running bootstrap: %w", err)
		}
		if err := txQ.createWorkflowStepRunsBatched(ctx, stepRuns); err != nil {
			return err
		}
		return nil
	})
}

// createWorkflowStepRunsBatched inserts the step runs of one workflow run in
// one statement, with the defaults and null encodings of CreateWorkflowStepRun.
//
//nolint:maintidx // one insert statement with per-column bindings.
func (q *Queries) createWorkflowStepRunsBatched(ctx context.Context, stepRuns []domain.WorkflowStepRun) error {
	if len(stepRuns) == 0 {
		return nil
	}
	n := len(stepRuns)
	ids := make([]string, n)
	workflowRunIDs := make([]string, n)
	workflowStepIDs := make([]string, n)
	stepRefs := make([]string, n)
	jobRunIDs := make([]string, n)
	statuses := make([]string, n)
	depsCompleted := make([]int, n)
	depsRequired := make([]int, n)
	outputs := make([]string, n)
	errorTexts := make([]string, n)
	startedAt := make([]*time.Time, n)
	finishedAt := make([]*time.Time, n)
	attempts := make([]int, n)
	advanced := make([]bool, n)
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.ID == "" {
			sr.ID = domain.NewIDString()
		}
		if sr.Status == "" {
			sr.Status = domain.StepPending
		}
		if sr.Attempt == 0 {
			sr.Attempt = 1
		}
		ids[i] = sr.ID
		workflowRunIDs[i] = sr.WorkflowRunID
		workflowStepIDs[i] = sr.WorkflowStepID
		stepRefs[i] = sr.StepRef
		jobRunIDs[i] = sr.JobRunID
		statuses[i] = string(sr.Status)
		depsCompleted[i] = sr.DepsCompleted
		depsRequired[i] = sr.DepsRequired
		outputs[i] = string(sr.Output)
		errorTexts[i] = sr.Error
		startedAt[i] = sr.StartedAt
		finishedAt[i] = sr.FinishedAt
		attempts[i] = sr.Attempt
		advanced[i] = sr.Counted
	}
	_, err := q.db.Exec(ctx, `
		WITH input AS (
			SELECT * FROM unnest(
				$1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[],
				$7::int[], $8::int[], $9::text[], $10::text[],
				$11::timestamptz[], $12::timestamptz[], $13::int[], $14::bool[]
			) AS s(id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
				deps_completed, deps_required, output, error, started_at, finished_at, attempt, advanced)
		)
		INSERT INTO workflow_step_runs (
			id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
			deps_completed, deps_required, output, error, started_at, finished_at, attempt, advanced
		)
		SELECT
			id, workflow_run_id, workflow_step_id, step_ref, NULLIF(job_run_id, '')::uuid, status,
			deps_completed, deps_required, NULLIF(output, '')::jsonb, NULLIF(error, ''), started_at, finished_at, attempt, advanced
		FROM input`,
		ids, workflowRunIDs, workflowStepIDs, stepRefs, jobRunIDs, statuses,
		depsCompleted, depsRequired, outputs, errorTexts, startedAt, finishedAt, attempts, advanced)
	if err != nil {
		return fmt.Errorf("create workflow step runs bootstrap: %w", err)
	}
	return nil
}

// CopyRunStates copies the run state of several runs in one statement. Each
// pair has the behavior of CopyRunState: existing target keys are kept, and
// earlier pairs win over later ones.
func (q *Queries) CopyRunStates(ctx context.Context, scope ProjectScope, copies []RunStateCopy) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CopyRunStates")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("copy run states: %w", err)
	}
	if len(copies) == 0 {
		return nil
	}
	fromRunIDs := make([]string, len(copies))
	toRunIDs := make([]string, len(copies))
	for i, stateCopy := range copies {
		fromRunIDs[i], toRunIDs[i] = stateCopy.FromRunID, stateCopy.ToRunID
	}
	_, err = q.db.Exec(ctx, `
		INSERT INTO run_state (run_id, state_key, value, updated_at)
		SELECT c.to_run_id, rs.state_key, rs.value, NOW()
		FROM unnest($1::uuid[], $2::uuid[]) WITH ORDINALITY AS c(from_run_id, to_run_id, ord)
		JOIN run_state rs ON rs.run_id = c.from_run_id
		ORDER BY c.ord
		ON CONFLICT DO NOTHING`, fromRunIDs, toRunIDs)
	if err != nil {
		return fmt.Errorf("copy run states: %w", err)
	}
	return nil
}

// takeWorkflowRunPlace holds the workflow's run-limit lock until the
// transaction ends and refuses run when maxRunning runs are running.
func (q *Queries) takeWorkflowRunPlace(ctx context.Context, run *domain.WorkflowRun, maxRunning int) error {
	scope, err := NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("lock workflow run limit: %w", err)
	}
	running, err := q.lockRunningWorkflowRuns(ctx, scope, run.WorkflowID)
	if err != nil {
		return err
	}
	if running >= maxRunning {
		return domain.WorkflowRunLimitReached(run.WorkflowID, maxRunning)
	}
	return nil
}

// lockRunningWorkflowRuns takes the workflow's run-limit lock for the rest of the
// transaction and returns how many of its runs are running. The count is a
// statement after the lock, so it sees the run of whoever held the lock before.
func (q *Queries) lockRunningWorkflowRuns(ctx context.Context, scope ProjectScope, workflowID string) (int, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("lock workflow run limit: %w", err)
	}
	if err := q.lockRunLimits(ctx, []string{workflowID}); err != nil {
		return 0, err
	}
	var running int
	if err := q.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM workflow_runs WHERE project_id = $1 AND workflow_id = $2 AND status = 'running'`,
		projectID, workflowID,
	).Scan(&running); err != nil {
		return 0, fmt.Errorf("count running workflow runs: %w", err)
	}
	return running, nil
}

// LockWorkflowRunLimits takes the run limit locks of the workflows until the
// transaction ends, in the order given. A caller that starts runs of several
// workflows in one transaction takes them all with it first, so that every such
// caller takes them in one order (specs/bulk-replay).
func (q *Queries) LockWorkflowRunLimits(ctx context.Context, scope ProjectScope, workflowIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockWorkflowRunLimits")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock workflow run limit: %w", err)
	}
	return q.lockRunLimits(ctx, workflowIDs)
}

func (q *Queries) lockRunLimits(ctx context.Context, workflowIDs []string) error {
	if _, err := q.db.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended('workflow-run-limit:' || w.id, 0)) FROM unnest($1::text[]) AS w(id)`,
		workflowIDs); err != nil {
		return fmt.Errorf("lock workflow run limit: %w", err)
	}
	return nil
}

func (q *Queries) ListStalledWorkflowRuns(ctx context.Context, threshold time.Duration) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStalledWorkflowRuns")
	defer span.End()

	query := `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, '')
		FROM workflow_runs wr
		WHERE wr.status = 'running'
		  AND wr.started_at IS NOT NULL
		  AND wr.started_at < NOW() - ($1::interval)
		  AND NOT EXISTS (
			SELECT 1 FROM workflow_step_runs sr
			WHERE sr.workflow_run_id = wr.id
			  AND sr.status = 'running'
		  )
		ORDER BY wr.started_at ASC
		LIMIT 200`

	interval := fmt.Sprintf("%f seconds", threshold.Seconds())
	rows, err := q.db.Query(ctx, query, interval)
	if err != nil {
		return nil, fmt.Errorf("list stalled workflow runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.WorkflowRun, 0, 16)
	for rows.Next() {
		run, scanErr := scanWorkflowRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list stalled workflow runs scan: %w", scanErr)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list stalled workflow runs rows: %w", err)
	}
	return runs, nil
}

// ListWorkflowRunsByTagScoped lists the workflow runs of the project that carry the tag, newest
// first. An empty tagValue matches any value of the key.
func (q *Queries) ListWorkflowRunsByTagScoped(ctx context.Context, scope TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowRunsByTagScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs by tag: %w", err)
	}

	query := `
		SELECT id, workflow_id, project_id, status, triggered_by, payload,
		       workflow_version, max_parallel_steps, error, started_at, finished_at, expires_at,
		       retry_of_run_id, parent_workflow_run_id, parent_step_run_id, created_at, tags, workflow_version_id, created_by, trace_context, workflow_snapshot_id, expected_completion_at, COALESCE(environment_id::text, '')
		FROM workflow_runs
		WHERE project_id = $1 AND ` + liveProject("$1")
	return listTagged(ctx, q.db, taggedQuery[domain.WorkflowRun]{
		op: "list workflow runs by tag", query: query, scan: scanWorkflowRun, environmentID: environmentID,
	}, sqlArgs{projectID, tagKey}, tagValue, limit, cursor)
}

// CountActiveWorkflowRunsByVersion returns the number of non-terminal workflow runs for a specific version.
func (q *Queries) CountActiveWorkflowRunsByVersion(ctx context.Context, workflowID, versionID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountActiveWorkflowRunsByVersion")
	defer span.End()

	var count int
	err := q.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM workflow_runs
		WHERE workflow_id = $1
		  AND workflow_version_id = $2
		  AND status IN ('pending', 'running', 'paused')
	`, workflowID, versionID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active workflow runs by version: %w", err)
	}
	return count, nil
}

// ActiveVersion represents a workflow version with active run counts.
type ActiveVersion struct {
	VersionID string `json:"version_id"`
	Version   int    `json:"version"`
	Pending   int    `json:"pending"`
	Running   int    `json:"running"`
	Paused    int    `json:"paused"`
	Total     int    `json:"total"`
}

// ListActiveWorkflowVersions groups active workflow runs by version with status counts.
func (q *Queries) ListActiveWorkflowVersions(ctx context.Context, workflowID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActiveWorkflowVersions")
	defer span.End()

	return q.listActiveWorkflowVersions(ctx, workflowID, "")
}

// ListActiveWorkflowVersionsScoped is ListActiveWorkflowVersions for the runs of a workflow of the
// project.
func (q *Queries) ListActiveWorkflowVersionsScoped(ctx context.Context, scope ProjectScope, workflowID string) ([]ActiveVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListActiveWorkflowVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list active workflow versions: %w", err)
	}
	return q.listActiveWorkflowVersions(ctx, workflowID, projectID)
}

// listActiveWorkflowVersions groups the active runs of a workflow by version. A projectID holds the
// runs to that project.
func (q *Queries) listActiveWorkflowVersions(ctx context.Context, workflowID, projectID string) ([]ActiveVersion, error) {
	within := ""
	args := []any{workflowID}
	if projectID != "" {
		within = " AND project_id = $2 AND " + liveProject("$2")
		args = append(args, projectID)
	}
	rows, err := q.db.Query(ctx, `
		SELECT
			COALESCE(workflow_version_id, ''),
			workflow_version,
			COUNT(*) FILTER (WHERE status = 'pending') AS pending,
			COUNT(*) FILTER (WHERE status = 'running') AS running,
			COUNT(*) FILTER (WHERE status = 'paused') AS paused,
			COUNT(*) AS total
		FROM workflow_runs
		WHERE workflow_id = $1
		  AND status IN ('pending', 'running', 'paused')`+within+`
		GROUP BY workflow_version_id, workflow_version
		ORDER BY workflow_version DESC
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("list active workflow versions: %w", err)
	}
	defer rows.Close()

	var versions []ActiveVersion
	for rows.Next() {
		var v ActiveVersion
		if err := rows.Scan(&v.VersionID, &v.Version, &v.Pending, &v.Running, &v.Paused, &v.Total); err != nil {
			return nil, fmt.Errorf("list active workflow versions scan: %w", err)
		}
		versions = append(versions, v)
	}
	return versions, rows.Err()
}
