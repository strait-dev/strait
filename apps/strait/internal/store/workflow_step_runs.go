package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreateWorkflowStepRun(ctx context.Context, sr *domain.WorkflowStepRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowStepRun")
	defer span.End()

	if sr.ID == "" {
		sr.ID = uuid.Must(uuid.NewV7()).String()
	}
	if sr.Status == "" {
		sr.Status = domain.StepPending
	}
	if sr.Attempt == 0 {
		sr.Attempt = 1
	}

	query := `
		INSERT INTO workflow_step_runs (
			id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
			deps_completed, deps_required, output, error, started_at, finished_at, attempt, advanced
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		RETURNING created_at`

	err := q.db.QueryRow(
		ctx,
		query,
		sr.ID,
		sr.WorkflowRunID,
		sr.WorkflowStepID,
		sr.StepRef,
		dbscan.NilIfEmptyString(sr.JobRunID),
		sr.Status,
		sr.DepsCompleted,
		sr.DepsRequired,
		dbscan.NilIfEmptyRawMessage(sr.Output),
		dbscan.NilIfEmptyString(sr.Error),
		sr.StartedAt,
		sr.FinishedAt,
		sr.Attempt,
		sr.Counted,
	).Scan(&sr.CreatedAt)
	if err != nil {
		return fmt.Errorf("create workflow step run: %w", err)
	}

	return nil
}

func (q *Queries) GetWorkflowStepRun(ctx context.Context, id string) (*domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowStepRun")
	defer span.End()

	return q.getWorkflowStepRun(ctx, id, "")
}

// GetWorkflowStepRunScoped is GetWorkflowStepRun for a step run of a workflow run of the project.
func (q *Queries) GetWorkflowStepRunScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowStepRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow step run: %w", err)
	}
	return q.getWorkflowStepRun(ctx, id, projectID)
}

// getWorkflowStepRun reads one step run. A projectID holds it to that project.
func (q *Queries) getWorkflowStepRun(ctx context.Context, id, projectID string) (*domain.WorkflowStepRun, error) {
	args := sqlArgs{id}
	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}

	sr, err := scanWorkflowStepRun(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowStepRunNotFound
		}
		return nil, fmt.Errorf("get workflow step run: %w", err)
	}

	return sr, nil
}

func (q *Queries) ListWorkflowStepRunsByIDs(ctx context.Context, ids []string) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowStepRunsByIDs")
	defer span.End()

	return q.listWorkflowStepRunsByIDs(ctx, ids, "")
}

// ListWorkflowStepRunsByIDsScoped is ListWorkflowStepRunsByIDs for step runs of workflow runs of the
// project. A step run of another project is left out.
func (q *Queries) ListWorkflowStepRunsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowStepRunsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow step runs by ids: %w", err)
	}
	return q.listWorkflowStepRunsByIDs(ctx, ids, projectID)
}

// listWorkflowStepRunsByIDs lists step runs by id. A projectID holds them to that project.
func (q *Queries) listWorkflowStepRunsByIDs(ctx context.Context, ids []string, projectID string) ([]domain.WorkflowStepRun, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE id = ANY($1)`
	args := sqlArgs{ids}
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow step runs by ids: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.WorkflowStepRun, 0, len(ids))
	for rows.Next() {
		sr, scanErr := scanWorkflowStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflow step runs by ids scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow step runs by ids rows: %w", err)
	}
	return stepRuns, nil
}

func (q *Queries) GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepRunByJobRunID")
	defer span.End()

	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE job_run_id = $1`

	sr, err := scanWorkflowStepRun(q.db.QueryRow(ctx, query, jobRunID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get step run by job run id: %w", err)
	}

	return sr, nil
}

func (q *Queries) ListStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsByWorkflowRun")
	defer span.End()

	return q.listStepRunsByWorkflowRun(ctx, workflowRunID, limit, cursor, "", "")
}

// ListStepRunsByWorkflowRunScoped is ListStepRunsByWorkflowRun for a workflow run of the project.
// A scope held to an environment leaves out the step runs of other environments.
func (q *Queries) ListStepRunsByWorkflowRunScoped(ctx context.Context, scope TenantScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsByWorkflowRunScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step runs by workflow run: %w", err)
	}
	return q.listStepRunsByWorkflowRun(ctx, workflowRunID, limit, cursor, projectID, environmentID)
}

// listStepRunsByWorkflowRun lists the step runs of a workflow run. A projectID holds the workflow
// run to that project, and an environmentID leaves out the step runs whose job run is in another
// environment. A pipeline run pinned to one environment can hold such a step once the step's job has
// moved. A job run that retention deleted is judged by where the step's job is now.
func (q *Queries) listStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int, cursor *domain.PageCursor, projectID, environmentID string) ([]domain.WorkflowStepRun, error) {
	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE workflow_run_id = $1`

	args := sqlArgs{workflowRunID}

	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	if environmentID != "" {
		query += stepRunInEnvironment(args.add(environmentID))
	}

	query += keysetAfter(&args, cursor, "created_at", "id", oldestFirst)
	query += keysetOrder("created_at", "id", oldestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list step runs by workflow run: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.WorkflowStepRun, 0, 16)
	for rows.Next() {
		sr, scanErr := scanWorkflowStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list step runs by workflow run scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list step runs by workflow run rows: %w", err)
	}

	return stepRuns, nil
}

// stepRunInEnvironment holds the step runs of a query over workflow_step_runs to the environment
// bound at param. A step without a job run belongs to its pipeline run.
func stepRunInEnvironment(param string) string {
	return `
		AND (workflow_step_runs.job_run_id IS NULL OR CASE
			WHEN EXISTS (SELECT 1 FROM runs r WHERE r.id = workflow_step_runs.job_run_id)
			THEN EXISTS (SELECT 1 FROM runs r WHERE r.id = workflow_step_runs.job_run_id AND r.environment_id = ` + param + `)
			ELSE EXISTS (SELECT 1 FROM workflow_steps s JOIN jobs j ON j.id = s.job_id
				WHERE s.id = workflow_step_runs.workflow_step_id AND j.environment_id = ` + param + `)
		END)`
}

func (q *Queries) ListRunnableStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunnableStepRunsByWorkflowRun")
	defer span.End()

	return q.listRunnableStepRunsByWorkflowRun(ctx, workflowRunID, limit, "")
}

// ListRunnableStepRunsByWorkflowRunScoped is ListRunnableStepRunsByWorkflowRun for a workflow run of
// the project.
func (q *Queries) ListRunnableStepRunsByWorkflowRunScoped(ctx context.Context, scope ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunnableStepRunsByWorkflowRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list runnable step runs by workflow run: %w", err)
	}
	return q.listRunnableStepRunsByWorkflowRun(ctx, workflowRunID, limit, projectID)
}

// listRunnableStepRunsByWorkflowRun lists the steps ready to start. A projectID holds the workflow run
// to that project.
func (q *Queries) listRunnableStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int, projectID string) ([]domain.WorkflowStepRun, error) {
	if limit <= 0 {
		limit = 10000
	}

	args := sqlArgs{workflowRunID}
	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE workflow_run_id = $1
		  AND status IN ('pending', 'waiting')
		  AND deps_completed = deps_required`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	query += `
		ORDER BY created_at ASC, step_ref ASC
		LIMIT ` + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runnable step runs by workflow run: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.WorkflowStepRun, 0, 16)
	for rows.Next() {
		sr, scanErr := scanWorkflowStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list runnable step runs by workflow run scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list runnable step runs by workflow run rows: %w", err)
	}

	return stepRuns, nil
}

func (q *Queries) ListRunningStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunningStepRunsByWorkflowRun")
	defer span.End()

	return q.listRunningStepRunsByWorkflowRun(ctx, workflowRunID, limit, "")
}

// ListRunningStepRunsByWorkflowRunScoped is ListRunningStepRunsByWorkflowRun for a workflow run of
// the project.
func (q *Queries) ListRunningStepRunsByWorkflowRunScoped(ctx context.Context, scope ProjectScope, workflowRunID string, limit int) ([]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunningStepRunsByWorkflowRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list running step runs by workflow run: %w", err)
	}
	return q.listRunningStepRunsByWorkflowRun(ctx, workflowRunID, limit, projectID)
}

// listRunningStepRunsByWorkflowRun lists the running steps. A projectID holds the workflow run to
// that project.
func (q *Queries) listRunningStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int, projectID string) ([]domain.WorkflowStepRun, error) {
	if limit <= 0 {
		limit = 10000
	}

	args := sqlArgs{workflowRunID}
	query := `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM workflow_step_runs
		WHERE workflow_run_id = $1 AND status = 'running'`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	query += `
		ORDER BY created_at ASC, step_ref ASC
		LIMIT ` + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list running step runs by workflow run: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.WorkflowStepRun, 0, 16)
	for rows.Next() {
		sr, scanErr := scanWorkflowStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list running step runs by workflow run scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list running step runs by workflow run rows: %w", err)
	}

	return stepRuns, nil
}

func (q *Queries) ListStepRunStatusesByWorkflowRun(ctx context.Context, workflowRunID string) (map[string]domain.StepRunStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunStatusesByWorkflowRun")
	defer span.End()

	return q.listStepRunStatusesByWorkflowRun(ctx, workflowRunID, "")
}

// ListStepRunStatusesByWorkflowRunScoped is ListStepRunStatusesByWorkflowRun for a workflow run of
// the project.
func (q *Queries) ListStepRunStatusesByWorkflowRunScoped(ctx context.Context, scope ProjectScope, workflowRunID string) (map[string]domain.StepRunStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunStatusesByWorkflowRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step run statuses by workflow run: %w", err)
	}
	return q.listStepRunStatusesByWorkflowRun(ctx, workflowRunID, projectID)
}

// listStepRunStatusesByWorkflowRun maps step ref to status. A projectID holds the workflow run to
// that project.
func (q *Queries) listStepRunStatusesByWorkflowRun(ctx context.Context, workflowRunID, projectID string) (map[string]domain.StepRunStatus, error) {
	args := sqlArgs{workflowRunID}
	query := `SELECT step_ref, status FROM workflow_step_runs WHERE workflow_run_id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list step run statuses by workflow run: %w", err)
	}
	defer rows.Close()

	statuses := make(map[string]domain.StepRunStatus, 16)
	for rows.Next() {
		var stepRef string
		var status string
		if err := rows.Scan(&stepRef, &status); err != nil {
			return nil, fmt.Errorf("list step run statuses by workflow run scan: %w", err)
		}
		statuses[stepRef] = domain.StepRunStatus(status)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list step run statuses by workflow run rows: %w", err)
	}

	return statuses, nil
}

func (q *Queries) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateStepRunStatus")
	defer span.End()

	return q.updateStepRunStatus(ctx, id, status, fields, "")
}

// UpdateStepRunStatusScoped is UpdateStepRunStatus for a step run of a workflow run of the project.
// One outside it is ErrWorkflowStepRunNotFound.
func (q *Queries) UpdateStepRunStatusScoped(ctx context.Context, scope ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateStepRunStatusScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update step run status: %w", err)
	}
	return q.updateStepRunStatus(ctx, id, status, fields, projectID)
}

// updateStepRunStatus moves a step run. A projectID holds it to a workflow run of that live
// project, in the statement itself; "" is the engine's own call by id.
func (q *Queries) updateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any, projectID string) error {
	allowedColumns := map[string]struct{}{
		"job_run_id":  {},
		"output":      {},
		"error":       {},
		"started_at":  {},
		"finished_at": {},
		"attempt":     {},
	}

	setClauses := []string{"status = $1"}
	distinctClauses := []string{"wsr.status IS DISTINCT FROM $1"}
	args := []any{status, id}
	param := 3

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		value := fields[key]
		if _, ok := allowedColumns[key]; !ok {
			return &domain.FieldError{Field: key}
		}

		if raw, ok := value.(json.RawMessage); ok {
			value = dbscan.NilIfEmptyRawMessage(raw)
		}
		if key == "job_run_id" || key == "error" {
			if text, ok := value.(string); ok {
				value = dbscan.NilIfEmptyString(text)
			}
		}

		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", key, param))
		distinctClauses = append(distinctClauses, fmt.Sprintf("wsr.%s IS DISTINCT FROM $%d", key, param))
		args = append(args, value)
		param++
	}

	// CAS guard: prevent transitions away from terminal statuses while still
	// allowing idempotent field updates on a step that is already in the target
	// status (e.g. adding output to a completed step).
	within := ""
	if projectID != "" {
		within = " AND " + stepRunOfProject("", fmt.Sprintf("$%d", param))
		args = append(args, projectID)
	}
	query := `
		WITH target AS MATERIALIZED (
			SELECT id
			FROM workflow_step_runs
			WHERE id = $2
			  AND (status NOT IN ('completed', 'failed', 'skipped', 'canceled') OR status = $1)` + within + `
		),
		updated AS (
			UPDATE workflow_step_runs wsr
			SET ` + strings.Join(setClauses, ", ") + `
			FROM target
			WHERE wsr.id = target.id
			  AND (` + strings.Join(distinctClauses, " OR ") + `)
			RETURNING 1
		)
		SELECT EXISTS(SELECT 1 FROM target), EXISTS(SELECT 1 FROM updated)`

	var found bool
	var updated bool
	err := q.db.QueryRow(ctx, query, args...).Scan(&found, &updated)
	if err != nil {
		return fmt.Errorf("update step run status: %w", err)
	}
	_ = updated

	if !found {
		return fmt.Errorf("%w: %s", ErrWorkflowStepRunNotFound, id)
	}

	return nil
}

func (q *Queries) UpdateStepRunStatusFrom(ctx context.Context, id string, from, to domain.StepRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateStepRunStatusFrom")
	defer span.End()

	allowedColumns := map[string]struct{}{
		"job_run_id":  {},
		"output":      {},
		"error":       {},
		"started_at":  {},
		"finished_at": {},
		"attempt":     {},
	}

	setClauses := []string{"status = $1"}
	distinctClauses := []string{"wsr.status IS DISTINCT FROM $1"}
	args := []any{to, id, from}
	param := 4

	keys := lo.Keys(fields)
	sort.Strings(keys)
	for _, key := range keys {
		value := fields[key]
		if _, ok := allowedColumns[key]; !ok {
			return &domain.FieldError{Field: key}
		}
		if raw, ok := value.(json.RawMessage); ok {
			value = dbscan.NilIfEmptyRawMessage(raw)
		}
		if key == "job_run_id" || key == "error" {
			if text, ok := value.(string); ok {
				value = dbscan.NilIfEmptyString(text)
			}
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", key, param))
		distinctClauses = append(distinctClauses, fmt.Sprintf("wsr.%s IS DISTINCT FROM $%d", key, param))
		args = append(args, value)
		param++
	}

	query := `
		WITH target AS MATERIALIZED (
			SELECT id
			FROM workflow_step_runs
			WHERE id = $2
			  AND status = $3
		),
		updated AS (
			UPDATE workflow_step_runs wsr
			SET ` + strings.Join(setClauses, ", ") + `
			FROM target
			WHERE wsr.id = target.id
			  AND wsr.status = $3
			  AND (` + strings.Join(distinctClauses, " OR ") + `)
			RETURNING 1
		)
		SELECT EXISTS(SELECT 1 FROM target), EXISTS(SELECT 1 FROM updated)`

	var found bool
	var updated bool
	err := q.db.QueryRow(ctx, query, args...).Scan(&found, &updated)
	if err != nil {
		return fmt.Errorf("update step run status from: %w", err)
	}
	if !found {
		return fmt.Errorf("%w: id %s from %s", ErrStepRunStatusConflict, id, from)
	}
	if !updated && from != to {
		return fmt.Errorf("%w: id %s from %s", ErrStepRunStatusConflict, id, from)
	}
	return nil
}

func (q *Queries) IncrementStepRunAttempt(ctx context.Context, id string, newAttempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IncrementStepRunAttempt")
	defer span.End()

	query := `
		UPDATE workflow_step_runs
		SET attempt = $1
		WHERE id = $2
		AND attempt = $3`

	tag, err := q.db.Exec(ctx, query, newAttempt, id, newAttempt-1)
	if err != nil {
		return fmt.Errorf("increment step run attempt: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrWorkflowStepRunNotFound, id)
	}
	return nil
}

func (q *Queries) GetStepOutputs(ctx context.Context, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepOutputs")
	defer span.End()

	return q.getStepOutputs(ctx, workflowRunID, stepRefs, "")
}

// GetStepOutputsScoped is GetStepOutputs for a workflow run of the project.
func (q *Queries) GetStepOutputsScoped(ctx context.Context, scope ProjectScope, workflowRunID string, stepRefs []string) (map[string]json.RawMessage, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepOutputsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get step outputs: %w", err)
	}
	return q.getStepOutputs(ctx, workflowRunID, stepRefs, projectID)
}

// getStepOutputs reads the outputs of the named steps. A projectID holds the workflow run to that
// project.
func (q *Queries) getStepOutputs(ctx context.Context, workflowRunID string, stepRefs []string, projectID string) (map[string]json.RawMessage, error) {
	args := sqlArgs{workflowRunID, stepRefs}
	query := `
		SELECT step_ref, output
		FROM workflow_step_runs
		WHERE workflow_run_id = $1 AND step_ref = ANY($2)`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get step outputs: %w", err)
	}
	defer rows.Close()

	outputs := make(map[string]json.RawMessage, len(stepRefs))
	for rows.Next() {
		var stepRef string
		var output []byte
		if scanErr := rows.Scan(&stepRef, &output); scanErr != nil {
			return nil, fmt.Errorf("get step outputs scan: %w", scanErr)
		}
		if output != nil {
			outputs[stepRef] = json.RawMessage(output)
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get step outputs rows: %w", err)
	}

	return outputs, nil
}

func (q *Queries) CountNonTerminalStepRuns(ctx context.Context, workflowRunID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountNonTerminalStepRuns")
	defer span.End()

	return q.countNonTerminalStepRuns(ctx, workflowRunID, "")
}

// CountNonTerminalStepRunsScoped is CountNonTerminalStepRuns for a workflow run of the project.
func (q *Queries) CountNonTerminalStepRunsScoped(ctx context.Context, scope ProjectScope, workflowRunID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountNonTerminalStepRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count non-terminal step runs: %w", err)
	}
	return q.countNonTerminalStepRuns(ctx, workflowRunID, projectID)
}

// countNonTerminalStepRuns counts the steps still to end. A projectID holds the workflow run to that
// project.
func (q *Queries) countNonTerminalStepRuns(ctx context.Context, workflowRunID, projectID string) (int, error) {
	args := sqlArgs{workflowRunID}
	query := `
		SELECT COUNT(*)
		FROM workflow_step_runs
		WHERE workflow_run_id = $1
		  AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}

	var count int
	if err := q.db.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count non-terminal step runs: %w", err)
	}
	return count, nil
}

func (q *Queries) ListFailedStepRunRefs(ctx context.Context, workflowRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFailedStepRunRefs")
	defer span.End()

	return q.listFailedStepRunRefs(ctx, workflowRunID, "")
}

// ListFailedStepRunRefsScoped is ListFailedStepRunRefs for a workflow run of the project.
func (q *Queries) ListFailedStepRunRefsScoped(ctx context.Context, scope ProjectScope, workflowRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFailedStepRunRefsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list failed step refs: %w", err)
	}
	return q.listFailedStepRunRefs(ctx, workflowRunID, projectID)
}

// listFailedStepRunRefs lists the refs of the failed steps. A projectID holds the workflow run to that
// project.
func (q *Queries) listFailedStepRunRefs(ctx context.Context, workflowRunID, projectID string) ([]string, error) {
	args := sqlArgs{workflowRunID}
	query := `SELECT step_ref FROM workflow_step_runs WHERE workflow_run_id = $1 AND status = 'failed'`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list failed step refs: %w", err)
	}
	defer rows.Close()

	refs := make([]string, 0, 8)
	for rows.Next() {
		var ref string
		if scanErr := rows.Scan(&ref); scanErr != nil {
			return nil, fmt.Errorf("list failed step refs scan: %w", scanErr)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list failed step refs rows: %w", err)
	}
	return refs, nil
}

type WorkflowStepCompletionSummary struct {
	NonTerminalCount int
	FailedStepRefs   []string
}

func (q *Queries) GetWorkflowStepCompletionSummary(ctx context.Context, workflowRunID string) (WorkflowStepCompletionSummary, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowStepCompletionSummary")
	defer span.End()

	return q.getWorkflowStepCompletionSummary(ctx, workflowRunID, "")
}

// GetWorkflowStepCompletionSummaryScoped is GetWorkflowStepCompletionSummary for a workflow run of the
// project.
func (q *Queries) GetWorkflowStepCompletionSummaryScoped(ctx context.Context, scope ProjectScope, workflowRunID string) (WorkflowStepCompletionSummary, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowStepCompletionSummaryScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return WorkflowStepCompletionSummary{}, fmt.Errorf("get workflow step completion summary: %w", err)
	}
	return q.getWorkflowStepCompletionSummary(ctx, workflowRunID, projectID)
}

// getWorkflowStepCompletionSummary counts the open steps and names the failed ones. A projectID holds
// the workflow run to that project.
func (q *Queries) getWorkflowStepCompletionSummary(ctx context.Context, workflowRunID, projectID string) (WorkflowStepCompletionSummary, error) {
	args := sqlArgs{workflowRunID}
	query := `
		SELECT
			COUNT(*) FILTER (WHERE status NOT IN ('completed', 'failed', 'skipped', 'canceled'))::int,
			COALESCE(array_agg(step_ref ORDER BY step_ref) FILTER (WHERE status = 'failed'), ARRAY[]::text[])
		FROM workflow_step_runs
		WHERE workflow_run_id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("", args.add(projectID))
	}

	var summary WorkflowStepCompletionSummary
	var failedRefs []string
	err := q.db.QueryRow(ctx, query, args...).Scan(&summary.NonTerminalCount, &failedRefs)
	if err != nil {
		return summary, fmt.Errorf("get workflow step completion summary: %w", err)
	}
	summary.FailedStepRefs = failedRefs
	return summary, nil
}

func (q *Queries) CancelNonTerminalStepRuns(ctx context.Context, workflowRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelNonTerminalStepRuns")
	defer span.End()

	return q.cancelNonTerminalStepRuns(ctx, workflowRunID, finishedAt, reason, "")
}

// CancelNonTerminalStepRunsScoped is CancelNonTerminalStepRuns for a workflow run of the project. A
// workflow run outside it has no step runs to cancel, so the answer is 0.
func (q *Queries) CancelNonTerminalStepRunsScoped(ctx context.Context, scope ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelNonTerminalStepRunsScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	return q.cancelNonTerminalStepRuns(ctx, workflowRunID, finishedAt, reason, projectID)
}

// stepRunOfProject holds a step run to a workflow run of a live project. param is the placeholder
// bound to the project id.
func stepRunOfProject(alias, param string) string {
	return `EXISTS (SELECT 1 FROM workflow_runs wr WHERE wr.id = ` + alias + `workflow_run_id AND wr.project_id = ` +
		param + ` AND ` + liveProject(param) + `)`
}

func (q *Queries) cancelNonTerminalStepRuns(ctx context.Context, workflowRunID string, finishedAt time.Time, reason, projectID string) (int64, error) {
	within := ""
	args := []any{workflowRunID, finishedAt, reason}
	if projectID != "" {
		within = " AND " + stepRunOfProject("", "$4")
		args = append(args, projectID)
	}
	query := `
		UPDATE workflow_step_runs
		SET status = 'canceled',
		    advanced = true,
		    finished_at = $2,
		    error = NULLIF($3, '')
		WHERE workflow_run_id = $1
		  AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')` + within

	tag, err := q.db.Exec(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (q *Queries) SkipStepRunsByRefs(ctx context.Context, workflowRunID string, refs []string, finishedAt time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SkipStepRunsByRefs")
	defer span.End()

	if len(refs) == 0 {
		return 0, nil
	}

	query := `
		UPDATE workflow_step_runs
		SET status = 'skipped', advanced = true, finished_at = $3
		WHERE workflow_run_id = $1
		  AND step_ref = ANY($2)
		  AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')`
	tag, err := q.db.Exec(ctx, query, workflowRunID, refs, finishedAt)
	if err != nil {
		return 0, fmt.Errorf("skip step runs by refs: %w", err)
	}
	return tag.RowsAffected(), nil
}

func scanWorkflowStepRun(scanner scanTarget) (*domain.WorkflowStepRun, error) {
	var sr domain.WorkflowStepRun
	var jobRunID *string
	var output []byte
	var stepRunError *string
	var startedAt *time.Time
	var finishedAt *time.Time
	var attempt int

	err := scanner.Scan(
		&sr.ID,
		&sr.WorkflowRunID,
		&sr.WorkflowStepID,
		&sr.StepRef,
		&jobRunID,
		&sr.Status,
		&sr.DepsCompleted,
		&sr.DepsRequired,
		&output,
		&stepRunError,
		&startedAt,
		&finishedAt,
		&attempt,
		&sr.CreatedAt,
	)
	if err != nil {
		return nil, err
	}

	if jobRunID != nil {
		sr.JobRunID = *jobRunID
	}
	if output != nil {
		sr.Output = json.RawMessage(output)
	}
	if stepRunError != nil {
		sr.Error = *stepRunError
	}
	sr.StartedAt = startedAt
	sr.FinishedAt = finishedAt
	sr.Attempt = attempt

	return &sr, nil
}

// GetCostGateDefaultAction looks up the cost_gate_default_action for a workflow step
// definition associated with the given step run ID. Returns empty string if not found.
func (q *Queries) GetCostGateDefaultAction(ctx context.Context, stepRunID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostGateDefaultAction")
	defer span.End()

	return q.getCostGateDefaultAction(ctx, stepRunID, "")
}

// GetCostGateDefaultActionScoped is GetCostGateDefaultAction for a step run of the project.
func (q *Queries) GetCostGateDefaultActionScoped(ctx context.Context, scope ProjectScope, stepRunID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostGateDefaultActionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("get cost gate default action: %w", err)
	}
	return q.getCostGateDefaultAction(ctx, stepRunID, projectID)
}

// getCostGateDefaultAction reads the default action of the step definition. A projectID holds the step
// run to that project.
func (q *Queries) getCostGateDefaultAction(ctx context.Context, stepRunID, projectID string) (string, error) {
	args := sqlArgs{stepRunID}
	query := `
		SELECT COALESCE(wvs.cost_gate_default_action, '')
		FROM workflow_step_runs wsr
		JOIN workflow_runs wr ON wr.id = wsr.workflow_run_id
		JOIN workflow_version_steps wvs
		  ON wvs.workflow_version_id = wr.workflow_id || ':v' || wr.workflow_version
		 AND wvs.step_ref = wsr.step_ref
		WHERE wsr.id = $1`
	if projectID != "" {
		project := args.add(projectID)
		query += " AND wr.project_id = " + project + " AND " + liveProject(project)
	}

	var action string
	if err := q.db.QueryRow(ctx, query, args...).Scan(&action); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("get cost gate default action: %w", err)
	}
	return action, nil
}

// OrphanedStepRun is a workflow step run whose associated job run has reached a terminal
// state but the step itself is still marked as 'running'.
type OrphanedStepRun struct {
	StepRunID     string
	StepRef       string
	WorkflowRunID string
	JobRunID      string
	JobStatus     domain.RunStateName
}

// ListOrphanedStepRuns returns running steps whose job run ended at least 10 s
// ago: a kill undid the transition that would have finished them. The grace
// keeps the reaper off a step its own process is about to advance; taking one up
// early costs nothing, because the transition counts a step once.
func (q *Queries) ListOrphanedStepRuns(ctx context.Context) ([]OrphanedStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOrphanedStepRuns")
	defer span.End()

	query := `
		SELECT wsr.id, wsr.step_ref, wsr.workflow_run_id, jr.id AS job_run_id, jr.state AS job_status
		FROM workflow_step_runs wsr
		JOIN runs jr ON jr.workflow_step_run_id = wsr.id AND jr.id = wsr.job_run_id
		WHERE wsr.status = 'running'
		  AND jr.state IN ('completed','failed','timed_out','canceled','dead_letter','expired')
		  AND jr.finished_at < NOW() - interval '10 seconds'
		  AND NOT EXISTS (SELECT 1 FROM timers t WHERE t.kind = 'step_advance' AND t.subject_id = wsr.id::text)
		  AND NOT EXISTS (
		      SELECT 1 FROM workflow_dead_letters d WHERE d.kind = 'step_advance' AND d.subject_id = wsr.id::text)
		ORDER BY jr.finished_at ASC
		LIMIT 100`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list orphaned step runs: %w", err)
	}
	defer rows.Close()

	var results []OrphanedStepRun
	for rows.Next() {
		var o OrphanedStepRun
		if err := rows.Scan(&o.StepRunID, &o.StepRef, &o.WorkflowRunID, &o.JobRunID, &o.JobStatus); err != nil {
			return nil, fmt.Errorf("scan orphaned step run: %w", err)
		}
		results = append(results, o)
	}
	return results, rows.Err()
}
