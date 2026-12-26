package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreatePipelineStepRun(ctx context.Context, sr *domain.PipelineStepRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineStepRun")
	defer span.End()

	if sr.ID == "" {
		sr.ID = domain.NewIDString()
	}
	if sr.Status == "" {
		sr.Status = domain.StepPending
	}
	if sr.Attempt == 0 {
		sr.Attempt = 1
	}

	query := `
		INSERT INTO pipeline_step_runs (
			id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
			deps_completed, deps_required, output, error, started_at, finished_at, attempt, advanced, output_ref
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15::jsonb)
		RETURNING created_at`

	err := q.db.QueryRow(
		ctx,
		query,
		sr.ID,
		sr.PipelineRunID,
		sr.PipelineStepID,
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
		valueRefText(sr.OutputRef),
	).Scan(&sr.CreatedAt)
	if err != nil {
		return fmt.Errorf("create pipeline step run: %w", err)
	}

	return nil
}

func (q *Queries) GetPipelineStepRun(ctx context.Context, id string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepRun")
	defer span.End()

	return q.getPipelineStepRun(ctx, id, "")
}

// GetPipelineStepRunScoped is GetPipelineStepRun for a step run of a pipeline run of the project.
func (q *Queries) GetPipelineStepRunScoped(ctx context.Context, scope ProjectScope, id string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline step run: %w", err)
	}
	return q.getPipelineStepRun(ctx, id, projectID)
}

// getPipelineStepRun reads one step run. A projectID holds it to that project.
func (q *Queries) getPipelineStepRun(ctx context.Context, id, projectID string) (*domain.PipelineStepRun, error) {
	args := sqlArgs{id}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("pipeline_run_id", args.add(projectID))
	}

	sr, err := scanPipelineStepRun(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineStepRunNotFound
		}
		return nil, fmt.Errorf("get pipeline step run: %w", err)
	}

	return sr, nil
}

func (q *Queries) ListPipelineStepRunsByIDs(ctx context.Context, ids []string) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineStepRunsByIDs")
	defer span.End()

	return q.listPipelineStepRunsByIDs(ctx, ids, "")
}

// ListPipelineStepRunsByIDsScoped is ListPipelineStepRunsByIDs for step runs of pipeline runs of the
// project. A step run of another project is left out.
func (q *Queries) ListPipelineStepRunsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineStepRunsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline step runs by ids: %w", err)
	}
	return q.listPipelineStepRunsByIDs(ctx, ids, projectID)
}

// listPipelineStepRunsByIDs lists step runs by id. A projectID holds them to that project.
func (q *Queries) listPipelineStepRunsByIDs(ctx context.Context, ids []string, projectID string) ([]domain.PipelineStepRun, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE id = ANY($1)`
	args := sqlArgs{ids}
	if projectID != "" {
		query += " AND " + stepRunOfProject("pipeline_run_id", args.add(projectID))
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline step runs by ids: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.PipelineStepRun, 0, len(ids))
	for rows.Next() {
		sr, scanErr := scanPipelineStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline step runs by ids scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline step runs by ids rows: %w", err)
	}
	return stepRuns, nil
}

func (q *Queries) GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepRunByJobRunID")
	defer span.End()

	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE job_run_id = $1`

	sr, err := scanPipelineStepRun(q.db.QueryRow(ctx, query, jobRunID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("get step run by job run id: %w", err)
	}

	return sr, nil
}

func (q *Queries) ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsByPipelineRun")
	defer span.End()

	return q.listStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor, "", "")
}

// ListStepRunsByPipelineRunScoped is ListStepRunsByPipelineRun for a pipeline run of the project.
// A scope held to an environment leaves out the step runs of other environments.
func (q *Queries) ListStepRunsByPipelineRunScoped(ctx context.Context, scope TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsByPipelineRunScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step runs by pipeline run: %w", err)
	}
	return q.listStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor, projectID, environmentID)
}

// listStepRunsByPipelineRun lists the step runs of a pipeline run. A projectID holds the pipeline
// run to that project, and an environmentID leaves out the step runs whose job run is in another
// environment. A pipeline run pinned to one environment can hold such a step once the step's job has
// moved. A job run that retention deleted is judged by where the step's job is now.
func (q *Queries) listStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor, projectID, environmentID string) ([]domain.PipelineStepRun, error) {
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1`

	args := sqlArgs{pipelineRunID}

	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}
	if environmentID != "" {
		query += stepRunInEnvironment(args.add(environmentID))
	}

	query += keysetAfter(&args, cursor, "created_at", "id", oldestFirst)
	query += keysetOrder("created_at", "id", oldestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list step runs by pipeline run: %w", err)
	}
	defer rows.Close()

	stepRuns := make([]domain.PipelineStepRun, 0, 16)
	for rows.Next() {
		sr, scanErr := scanPipelineStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list step runs by pipeline run scan: %w", scanErr)
		}
		stepRuns = append(stepRuns, *sr)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list step runs by pipeline run rows: %w", err)
	}

	return stepRuns, nil
}

// stepRunInEnvironment holds the step runs of a query over pipeline_step_runs to the environment
// bound at param. A step without a job run belongs to its pipeline run.
func stepRunInEnvironment(param string) string {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	return `
		AND (pipeline_step_runs.job_run_id IS NULL OR CASE
			WHEN EXISTS (SELECT 1 FROM runs r WHERE r.id = pipeline_step_runs.job_run_id)
			THEN EXISTS (SELECT 1 FROM runs r WHERE r.id = pipeline_step_runs.job_run_id AND r.environment_id = ` + param + `)
			ELSE EXISTS (SELECT 1 FROM runs w ` + stepOfRun("w", "pipeline_step_runs") + `
				JOIN jobs j ON j.id = (s.step ->> 'job_id')::uuid
				WHERE w.id = pipeline_step_runs.pipeline_run_id AND w.kind = 'pipeline' AND j.environment_id = ` + param + `)
		END)`
}

// ofStepRunInEnvironment holds the rows about a step run, whose id is in column, to the environment bound at param.
func ofStepRunInEnvironment(column, param string) string {
	return `
		AND EXISTS (SELECT 1 FROM pipeline_step_runs WHERE pipeline_step_runs.id = ` + column + stepRunInEnvironment(param) + `)`
}

func (q *Queries) ListRunnableStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunnableStepRunsByPipelineRun")
	defer span.End()

	return q.listRunnableStepRunsByPipelineRun(ctx, pipelineRunID, limit, "")
}

// ListRunnableStepRunsByPipelineRunScoped is ListRunnableStepRunsByPipelineRun for a pipeline run of
// the project.
func (q *Queries) ListRunnableStepRunsByPipelineRunScoped(ctx context.Context, scope ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunnableStepRunsByPipelineRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list runnable step runs by pipeline run: %w", err)
	}
	return q.listRunnableStepRunsByPipelineRun(ctx, pipelineRunID, limit, projectID)
}

// listRunnableStepRunsByPipelineRun lists the steps ready to start. A projectID holds the pipeline run
// to that project.
func (q *Queries) listRunnableStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, projectID string) ([]domain.PipelineStepRun, error) {
	return q.listStepRunsWhere(ctx, "list runnable step runs by pipeline run", `status IN ('pending', 'waiting')
		  AND deps_completed = deps_required`, pipelineRunID, limit, projectID)
}

func (q *Queries) ListRunningStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunningStepRunsByPipelineRun")
	defer span.End()

	return q.listRunningStepRunsByPipelineRun(ctx, pipelineRunID, limit, "")
}

// ListRunningStepRunsByPipelineRunScoped is ListRunningStepRunsByPipelineRun for a pipeline run of
// the project.
func (q *Queries) ListRunningStepRunsByPipelineRunScoped(ctx context.Context, scope ProjectScope, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunningStepRunsByPipelineRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list running step runs by pipeline run: %w", err)
	}
	return q.listRunningStepRunsByPipelineRun(ctx, pipelineRunID, limit, projectID)
}

// listRunningStepRunsByPipelineRun lists the running steps. A projectID holds the pipeline run to
// that project.
func (q *Queries) listRunningStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, projectID string) ([]domain.PipelineStepRun, error) {
	return q.listStepRunsWhere(ctx, "list running step runs by pipeline run", `status = 'running'`, pipelineRunID, limit, projectID)
}

// listStepRunsWhere lists the step runs of a pipeline run that match condition,
// oldest first. A projectID holds the pipeline run to that project.
func (q *Queries) listStepRunsWhere(ctx context.Context, op, condition, pipelineRunID string, limit int, projectID string) ([]domain.PipelineStepRun, error) {
	if limit <= 0 {
		limit = 10000
	}

	args := sqlArgs{pipelineRunID}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1
		  AND ` + condition
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}
	query += `
		ORDER BY created_at ASC, step_ref ASC
		LIMIT ` + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()

	stepRuns := make([]domain.PipelineStepRun, 0, 16)
	for rows.Next() {
		sr, err := scanPipelineStepRun(rows)
		if err != nil {
			return nil, fmt.Errorf("%s scan: %w", op, err)
		}
		stepRuns = append(stepRuns, *sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return stepRuns, nil
}

func (q *Queries) ListStepRunStatusesByPipelineRun(ctx context.Context, pipelineRunID string) (map[string]domain.StepRunStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunStatusesByPipelineRun")
	defer span.End()

	return q.listStepRunStatusesByPipelineRun(ctx, pipelineRunID, "")
}

// ListStepRunStatusesByPipelineRunScoped is ListStepRunStatusesByPipelineRun for a pipeline run of
// the project.
func (q *Queries) ListStepRunStatusesByPipelineRunScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) (map[string]domain.StepRunStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunStatusesByPipelineRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step run statuses by pipeline run: %w", err)
	}
	return q.listStepRunStatusesByPipelineRun(ctx, pipelineRunID, projectID)
}

// listStepRunStatusesByPipelineRun maps step ref to status. A projectID holds the pipeline run to
// that project.
func (q *Queries) listStepRunStatusesByPipelineRun(ctx context.Context, pipelineRunID, projectID string) (map[string]domain.StepRunStatus, error) {
	args := sqlArgs{pipelineRunID}
	query := `SELECT step_ref, status FROM pipeline_step_runs WHERE pipeline_run_id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list step run statuses by pipeline run: %w", err)
	}
	defer rows.Close()

	statuses := make(map[string]domain.StepRunStatus, 16)
	for rows.Next() {
		var stepRef string
		var status string
		if err := rows.Scan(&stepRef, &status); err != nil {
			return nil, fmt.Errorf("list step run statuses by pipeline run scan: %w", err)
		}
		statuses[stepRef] = domain.StepRunStatus(status)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list step run statuses by pipeline run rows: %w", err)
	}

	return statuses, nil
}

func (q *Queries) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateStepRunStatus")
	defer span.End()

	return q.updateStepRunStatus(ctx, id, status, fields, "")
}

// UpdateStepRunStatusScoped is UpdateStepRunStatus for a step run of a pipeline run of the project.
// One outside it is ErrPipelineStepRunNotFound.
func (q *Queries) UpdateStepRunStatusScoped(ctx context.Context, scope ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateStepRunStatusScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update step run status: %w", err)
	}
	return q.updateStepRunStatus(ctx, id, status, fields, projectID)
}

// updateStepRunStatus moves a step run. A projectID holds it to a pipeline run of that live
// project, in the statement itself; "" is the engine's own call by id.
//
//nolint:maintidx // One fenced move built clause by clause.
func (q *Queries) updateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any, projectID string) error {
	//nolint:goconst // SEC-066 reads the allowlist keys as literals.
	allowedColumns := map[string]struct{}{
		"job_run_id":  {},
		"output":      {},
		"error":       {},
		"started_at":  {},
		"finished_at": {},
		"attempt":     {},
	}

	setClauses := []string{setStatusClause}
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
		if key == fieldJobRunID || key == fieldError {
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
		within = " AND " + stepRunOfProject("pipeline_run_id", fmt.Sprintf("$%d", param))
		args = append(args, projectID)
	}
	query := `
		WITH target AS MATERIALIZED (
			SELECT id
			FROM pipeline_step_runs
			WHERE id = $2
			  AND (status NOT IN ('completed', 'failed', 'skipped', 'canceled') OR status = $1)` + within + `
		),
		updated AS (
			UPDATE pipeline_step_runs wsr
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
		return fmt.Errorf("%w: %s", ErrPipelineStepRunNotFound, id)
	}

	return nil
}

//nolint:maintidx // One fenced move built clause by clause.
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

	setClauses := []string{setStatusClause}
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
		if key == fieldJobRunID || key == fieldError {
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
			FROM pipeline_step_runs
			WHERE id = $2
			  AND status = $3
		),
		updated AS (
			UPDATE pipeline_step_runs wsr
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
		UPDATE pipeline_step_runs
		SET attempt = $1
		WHERE id = $2
		AND attempt = $3`

	tag, err := q.db.Exec(ctx, query, newAttempt, id, newAttempt-1)
	if err != nil {
		return fmt.Errorf("increment step run attempt: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrPipelineStepRunNotFound, id)
	}
	return nil
}

// StepOutput is what a step that ended gave: the output itself, or the reference to it when it is kept in
// object storage. The step run is the owner that may read the value of a reference.
type StepOutput struct {
	StepRunID string
	Inline    json.RawMessage
	Ref       *domain.ValueRef
}

// GetStepOutputs returns the outputs of the named steps by step ref. A step without one is left out.
func (q *Queries) GetStepOutputs(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]StepOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepOutputs")
	defer span.End()

	return q.getStepOutputs(ctx, pipelineRunID, stepRefs, "")
}

// GetStepOutputsScoped is GetStepOutputs for a pipeline run of the project.
func (q *Queries) GetStepOutputsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string, stepRefs []string) (map[string]StepOutput, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepOutputsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get step outputs: %w", err)
	}
	return q.getStepOutputs(ctx, pipelineRunID, stepRefs, projectID)
}

// getStepOutputs reads the outputs of the named steps. A projectID holds the pipeline run to that
// project.
func (q *Queries) getStepOutputs(ctx context.Context, pipelineRunID string, stepRefs []string, projectID string) (map[string]StepOutput, error) {
	args := sqlArgs{pipelineRunID, stepRefs}
	query := `
		SELECT step_ref, id, output, output_ref
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1 AND step_ref = ANY($2)`
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get step outputs: %w", err)
	}
	defer rows.Close()

	outputs := make(map[string]StepOutput, len(stepRefs))
	for rows.Next() {
		var stepRef string
		var output StepOutput
		if scanErr := rows.Scan(&stepRef, &output.StepRunID, (*[]byte)(&output.Inline), &output.Ref); scanErr != nil {
			return nil, fmt.Errorf("get step outputs scan: %w", scanErr)
		}
		if output.Inline != nil || output.Ref != nil {
			outputs[stepRef] = output
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get step outputs rows: %w", err)
	}

	return outputs, nil
}

func (q *Queries) CountNonTerminalStepRuns(ctx context.Context, pipelineRunID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountNonTerminalStepRuns")
	defer span.End()

	return q.countNonTerminalStepRuns(ctx, pipelineRunID, "")
}

// CountNonTerminalStepRunsScoped is CountNonTerminalStepRuns for a pipeline run of the project.
func (q *Queries) CountNonTerminalStepRunsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountNonTerminalStepRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("count non-terminal step runs: %w", err)
	}
	return q.countNonTerminalStepRuns(ctx, pipelineRunID, projectID)
}

// countNonTerminalStepRuns counts the steps still to end. A projectID holds the pipeline run to that
// project.
func (q *Queries) countNonTerminalStepRuns(ctx context.Context, pipelineRunID, projectID string) (int, error) {
	args := sqlArgs{pipelineRunID}
	query := `
		SELECT COUNT(*)
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1
		  AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')`
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}

	var count int
	if err := q.db.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count non-terminal step runs: %w", err)
	}
	return count, nil
}

func (q *Queries) ListFailedStepRunRefs(ctx context.Context, pipelineRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFailedStepRunRefs")
	defer span.End()

	return q.listFailedStepRunRefs(ctx, pipelineRunID, "")
}

// ListFailedStepRunRefsScoped is ListFailedStepRunRefs for a pipeline run of the project.
func (q *Queries) ListFailedStepRunRefsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListFailedStepRunRefsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list failed step refs: %w", err)
	}
	return q.listFailedStepRunRefs(ctx, pipelineRunID, projectID)
}

// listFailedStepRunRefs lists the refs of the failed steps. A projectID holds the pipeline run to that
// project.
func (q *Queries) listFailedStepRunRefs(ctx context.Context, pipelineRunID, projectID string) ([]string, error) {
	args := sqlArgs{pipelineRunID}
	query := `SELECT step_ref FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND status = 'failed'`
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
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

type PipelineStepCompletionSummary struct {
	NonTerminalCount int
	// FailedStepRefs are the steps that did not do their work: the failed and the canceled ones.
	FailedStepRefs []string
}

func (q *Queries) GetPipelineStepCompletionSummary(ctx context.Context, pipelineRunID string) (PipelineStepCompletionSummary, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepCompletionSummary")
	defer span.End()

	return q.getPipelineStepCompletionSummary(ctx, pipelineRunID, "")
}

// GetPipelineStepCompletionSummaryScoped is GetPipelineStepCompletionSummary for a pipeline run of the
// project.
func (q *Queries) GetPipelineStepCompletionSummaryScoped(ctx context.Context, scope ProjectScope, pipelineRunID string) (PipelineStepCompletionSummary, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepCompletionSummaryScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return PipelineStepCompletionSummary{}, fmt.Errorf("get pipeline step completion summary: %w", err)
	}
	return q.getPipelineStepCompletionSummary(ctx, pipelineRunID, projectID)
}

// getPipelineStepCompletionSummary counts the open steps and names the failed and canceled ones. A projectID holds
// the pipeline run to that project.
func (q *Queries) getPipelineStepCompletionSummary(ctx context.Context, pipelineRunID, projectID string) (PipelineStepCompletionSummary, error) {
	args := sqlArgs{pipelineRunID}
	query := `
		SELECT
			COUNT(*) FILTER (WHERE status NOT IN ('completed', 'failed', 'skipped', 'canceled'))::int,
			COALESCE(array_agg(step_ref ORDER BY step_ref) FILTER (WHERE status IN ('failed', 'canceled')), ARRAY[]::text[])
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("$1", args.add(projectID))
	}

	var summary PipelineStepCompletionSummary
	var failedRefs []string
	err := q.db.QueryRow(ctx, query, args...).Scan(&summary.NonTerminalCount, &failedRefs)
	if err != nil {
		return summary, fmt.Errorf("get pipeline step completion summary: %w", err)
	}
	summary.FailedStepRefs = failedRefs
	return summary, nil
}

func (q *Queries) CancelNonTerminalStepRuns(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelNonTerminalStepRuns")
	defer span.End()

	tag, err := q.db.Exec(ctx, cancelStepRunsSQL, pipelineRunID, finishedAt, reason)
	if err != nil {
		return 0, fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	return tag.RowsAffected(), nil
}

// CanceledSteps is what the end of a pipeline run canceled below it.
type CanceledSteps struct {
	Steps int64
	// AskedPeople is true when an approval of the run still waits. The caller cancels it.
	AskedPeople bool
}

// CancelNonTerminalStepRunsScoped is CancelNonTerminalStepRuns for a pipeline run of the project that
// ends: it also cancels the waits of the run, in the same statement. A pipeline run outside the
// project has nothing to cancel.
func (q *Queries) CancelNonTerminalStepRunsScoped(ctx context.Context, scope ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (CanceledSteps, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelNonTerminalStepRunsScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return CanceledSteps{}, fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	var canceled CanceledSteps
	if err := q.db.QueryRow(ctx, `
		WITH steps AS (`+cancelStepRunsSQL+` AND `+stepRunOfProject("$1", "$4")+` RETURNING 1),
		waits AS (
			UPDATE run_waits SET status = 'canceled', error = 'pipeline canceled'
			WHERE pipeline_run_id = $1 AND status = 'waiting' AND project_id = $4
		)
		SELECT (SELECT count(*) FROM steps),
		       EXISTS (SELECT 1 FROM approvals WHERE project_id = $4 AND run_id = $1 AND state = 'pending')`,
		pipelineRunID, finishedAt, reason, projectID).Scan(&canceled.Steps, &canceled.AskedPeople); err != nil {
		return CanceledSteps{}, fmt.Errorf("cancel non-terminal step runs: %w", err)
	}
	return canceled, nil
}

// stepRunOfProject holds a step run to a pipeline run of a live project. run names the pipeline run:
// a column, or the placeholder bound to its id, which is then looked up once for the statement.
// param is the placeholder bound to the project id.
//
// The run is read by a scalar subquery and not by EXISTS, which the planner may turn around: it then
// reads every run of the project, job runs too, to find one pipeline run.
func stepRunOfProject(run, param string) string {
	return `(SELECT wr.project_id FROM runs wr WHERE wr.id = ` + run + ` AND wr.kind = 'pipeline') = ` +
		param + ` AND ` + liveProject(param)
}

const cancelStepRunsSQL = `
		UPDATE pipeline_step_runs
		SET status = 'canceled',
		    advanced = true,
		    finished_at = $2,
		    error = NULLIF($3, '')
		WHERE pipeline_run_id = $1
		  AND status NOT IN ('completed', 'failed', 'skipped', 'canceled')`

// SkippedSteps is what SkipStepRunsByRefs skipped.
type SkippedSteps struct {
	Steps int64
	// AskedPeople names the skipped step runs whose approval still waits. The caller cancels it.
	AskedPeople []string
}

// SkipStepRunsByRefs skips the named steps that have not started or that wait, and closes the waits
// of those that wait: a wait left open would take the next event of its key from a step that needs
// it (specs/event-wait). A step that runs keeps running: running to skipped is no move of the step
// table, and its job run would go on with no step to end. A step that runs or waits is reached when
// an operator completed a step between it and the failed one.
func (q *Queries) SkipStepRunsByRefs(ctx context.Context, pipelineRunID string, refs []string, finishedAt time.Time) (SkippedSteps, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SkipStepRunsByRefs")
	defer span.End()

	if len(refs) == 0 {
		return SkippedSteps{}, nil
	}

	query := `
		WITH skipped AS (
			UPDATE pipeline_step_runs
			SET status = 'skipped', advanced = true, finished_at = $3
			WHERE pipeline_run_id = $1
			  AND step_ref = ANY($2)
			  AND status IN ('pending', 'waiting')
			RETURNING id
		),
		waits AS (
			UPDATE run_waits SET status = 'canceled', error = 'step skipped', updated_at = now()
			WHERE pipeline_run_id = $1 AND status = 'waiting' AND pipeline_step_run_id IN (SELECT id FROM skipped)
		)
		SELECT (SELECT count(*) FROM skipped),
		       ARRAY(SELECT a.pipeline_step_run_id::text FROM approvals a
		             WHERE a.project_id = (SELECT r.project_id FROM runs r WHERE r.id = $1 AND r.kind = 'pipeline')
		               AND a.run_id = $1 AND a.state = 'pending' AND a.pipeline_step_run_id IN (SELECT id FROM skipped)
		             ORDER BY a.id)`
	var skipped SkippedSteps
	if err := q.db.QueryRow(ctx, query, pipelineRunID, refs, finishedAt).Scan(&skipped.Steps, &skipped.AskedPeople); err != nil {
		return SkippedSteps{}, fmt.Errorf("skip step runs by refs: %w", err)
	}
	return skipped, nil
}

// CancelStepWaitsScoped closes the open waits of a step that an operator ends by hand, for an event
// or for a sleep, so that a later event goes to a step that still waits. The timers of the waits stay,
// and do nothing when they fire: the timer driver takes a timer before the run, so a writer that
// holds the run and deletes the timer could deadlock with it (specs/lockorder, EndLeavesTimer).
// The caller holds the pipeline run.
func (q *Queries) CancelStepWaitsScoped(ctx context.Context, scope ProjectScope, pipelineRunID, stepRunID, reason string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelStepWaitsScoped")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("cancel waits of step: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE run_waits SET status = 'canceled', error = $4, updated_at = now()
		WHERE project_id = $1 AND pipeline_run_id = $2 AND pipeline_step_run_id = $3 AND status = 'waiting'`,
		projectID, pipelineRunID, stepRunID, reason); err != nil {
		return fmt.Errorf("cancel waits of step: %w", err)
	}
	return nil
}

func scanPipelineStepRun(scanner scanTarget) (*domain.PipelineStepRun, error) {
	dest, finish := pipelineStepRunScan()
	if err := scanner.Scan(dest...); err != nil {
		return nil, err
	}
	return finish(), nil
}

// pipelineStepRunScan returns the destinations of the columns of a step run and the function that
// builds the step run once they hold a row, so that a row with more columns than the step run's
// can be scanned in one call.
func pipelineStepRunScan() (dest []any, finish func() *domain.PipelineStepRun) {
	var sr domain.PipelineStepRun
	var jobRunID *string
	var output []byte
	var stepRunError *string
	var startedAt *time.Time
	var finishedAt *time.Time
	var attempt int

	dest = []any{
		&sr.ID,
		&sr.PipelineRunID,
		&sr.PipelineStepID,
		&sr.StepRef,
		&jobRunID,
		&sr.Status,
		&sr.DepsCompleted,
		&sr.DepsRequired,
		&output,
		&sr.OutputRef,
		&stepRunError,
		&startedAt,
		&finishedAt,
		&attempt,
		&sr.CreatedAt,
	}
	return dest, func() *domain.PipelineStepRun {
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
		return &sr
	}
}

func (q *Queries) GetStepRunByPipelineRunAndRef(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepRunByPipelineRunAndRef")
	defer span.End()

	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1 AND step_ref = $2`

	stepRun, err := scanPipelineStepRun(q.db.QueryRow(ctx, query, pipelineRunID, stepRef))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineStepRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get step run by pipeline run and ref: %w", err)
	}
	return stepRun, nil
}

// GetStepRunByPipelineRunAndRefScoped is GetStepRunByPipelineRunAndRef for a step run of a pipeline
// run of the project. A step run of another project is not found, with the error of a missing row.
func (q *Queries) GetStepRunByPipelineRunAndRefScoped(ctx context.Context, scope ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepRunByPipelineRunAndRefScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get step run by pipeline run and ref: %w", err)
	}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, output_ref, error, started_at, finished_at, attempt, created_at
		FROM pipeline_step_runs
		WHERE pipeline_run_id = $1 AND step_ref = $2 AND ` + stepRunOfProject("$1", "$3")

	stepRun, err := scanPipelineStepRun(q.db.QueryRow(ctx, query, pipelineRunID, stepRef, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineStepRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get step run by pipeline run and ref: %w", err)
	}
	return stepRun, nil
}

// OrphanedStepRun is a pipeline step run whose associated job run has reached a terminal
// state but the step itself is still marked as 'running'.
type OrphanedStepRun struct {
	StepRunID     string
	StepRef       string
	PipelineRunID string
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

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		SELECT wsr.id, wsr.step_ref, wsr.pipeline_run_id, jr.id AS job_run_id, jr.state AS job_status
		FROM pipeline_step_runs wsr
		JOIN runs jr ON jr.pipeline_step_run_id = wsr.id AND jr.id = wsr.job_run_id
		WHERE wsr.status = 'running'
		  AND jr.state IN ('completed','failed','timed_out','canceled','dead_letter','expired')
		  AND jr.finished_at < NOW() - interval '10 seconds'
		  AND NOT EXISTS (SELECT 1 FROM timers t WHERE t.kind = 'step_advance' AND t.subject_id = wsr.id::text)
		  AND NOT EXISTS (
		      SELECT 1 FROM pipeline_dead_letters d WHERE d.kind = 'step_advance' AND d.subject_id = wsr.id::text)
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
		if err := rows.Scan(&o.StepRunID, &o.StepRef, &o.PipelineRunID, &o.JobRunID, &o.JobStatus); err != nil {
			return nil, fmt.Errorf("scan orphaned step run: %w", err)
		}
		results = append(results, o)
	}
	return results, rows.Err()
}
