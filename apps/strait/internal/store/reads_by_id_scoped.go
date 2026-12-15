package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The reads by id a request makes on behalf of a tenant. A row outside the
// scope is not found, with the same error as an id that has no row.

// GetJobScoped is GetJob for a job of the scope.
func (q *Queries) GetJobScoped(ctx context.Context, scope TenantScope, id string) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	job, err := scanJob(q.db.QueryRow(ctx, jobSelect+`
		WHERE id = $1 AND project_id = $2
		  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), id, projectID, environmentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

// GetWorkflowScoped is GetWorkflow for a workflow of the project.
func (q *Queries) GetWorkflowScoped(ctx context.Context, scope ProjectScope, id string) (*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	workflow, err := scanWorkflow(q.db.QueryRow(ctx, workflowSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return workflow, nil
}

// GetWorkflowRunScoped is GetWorkflowRun for a workflow run of the project.
func (q *Queries) GetWorkflowRunScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	run, err := scanWorkflowRun(q.db.QueryRow(ctx, workflowRunSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	return run, nil
}

// GetWorkflowRunsByIDsScoped is GetWorkflowRunsByIDs for workflow runs of the
// project. Duplicate, empty and unknown IDs have no entry.
func (q *Queries) GetWorkflowRunsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.WorkflowRun, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow runs by ids: %w", err)
	}
	return q.getWorkflowRunsByIDs(ctx, "store.GetWorkflowRunsByIDsScoped", projectID, ids)
}

// WorkflowVersionRef names one version of a workflow.
type WorkflowVersionRef struct {
	WorkflowID string
	Version    int
}

// RunStateCopy copies the state of one run to another.
type RunStateCopy struct {
	FromRunID string
	ToRunID   string
}

func uniqueIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// GetWorkflowsByIDsScoped reads the workflows of the project that exist among
// ids, keyed by ID. Duplicate, empty and unknown IDs have no entry.
//
//nolint:dupl // the workflow and job id reads share the same query shape and scan adapters.
func (q *Queries) GetWorkflowsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflows by ids: %w", err)
	}
	ids = uniqueIDs(ids)
	workflows := make(map[string]*domain.Workflow, len(ids))
	if len(ids) == 0 {
		return workflows, nil
	}
	rows, err := q.db.Query(ctx, workflowSelect+`
		WHERE id = ANY($1::uuid[]) AND project_id = $2 AND `+liveProject("$2"), ids, projectID)
	if err != nil {
		return nil, fmt.Errorf("get workflows by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		wf, scanErr := scanWorkflow(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get workflows by ids scan: %w", scanErr)
		}
		workflows[wf.ID] = wf
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get workflows by ids rows: %w", err)
	}
	return workflows, nil
}

// GetJobsByIDsScoped reads the jobs of the project that exist among ids, keyed
// by ID. Duplicate, empty and unknown IDs have no entry.
//
//nolint:dupl // the workflow and job id reads share the same query shape and scan adapters.
func (q *Queries) GetJobsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	ids = uniqueIDs(ids)
	jobs := make(map[string]*domain.Job, len(ids))
	if len(ids) == 0 {
		return jobs, nil
	}
	rows, err := q.db.Query(ctx, jobSelect+`
		WHERE id = ANY($1::uuid[]) AND project_id = $2 AND `+liveProject("$2"), ids, projectID)
	if err != nil {
		return nil, fmt.Errorf("get jobs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		job, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get jobs by ids scan: %w", scanErr)
		}
		jobs[job.ID] = job
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get jobs by ids rows: %w", err)
	}
	return jobs, nil
}

// prefixedScanner prepends values to the destinations of the scanner it wraps.
type prefixedScanner struct {
	target scanTarget
	prefix []any
}

func (s prefixedScanner) Scan(dest ...any) error {
	all := make([]any, 0, len(s.prefix)+len(dest))
	all = append(all, s.prefix...)
	all = append(all, dest...)
	return s.target.Scan(all...)
}

// ListStepsByWorkflowVersionsScoped reads the steps of several versions of
// workflows of the project in one statement, keyed by workflow and version. The
// steps of each version are in creation order, as ListStepsByWorkflowVersionScoped
// lists them.
//
//nolint:maintidx // one query path with per-row scanning
func (q *Queries) ListStepsByWorkflowVersionsScoped(ctx context.Context, scope ProjectScope, refs []WorkflowVersionRef) (map[WorkflowVersionRef][]domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByWorkflowVersionsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list steps by workflow versions: %w", err)
	}
	unique := make([]WorkflowVersionRef, 0, len(refs))
	seen := make(map[WorkflowVersionRef]struct{}, len(refs))
	for _, ref := range refs {
		if ref.WorkflowID == "" {
			continue
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		unique = append(unique, ref)
	}
	steps := make(map[WorkflowVersionRef][]domain.WorkflowStep, len(unique))
	if len(unique) == 0 {
		return steps, nil
	}
	workflowIDs := make([]string, len(unique))
	versions := make([]int, len(unique))
	for i, ref := range unique {
		workflowIDs[i], versions[i] = ref.WorkflowID, ref.Version
		steps[ref] = make([]domain.WorkflowStep, 0, 4)
	}
	rows, err := q.db.Query(ctx, `
		SELECT
			wv.workflow_id,
			wv.version,
			wvs.workflow_step_id,
			wv.workflow_id,
			wvs.job_id,
			wvs.step_ref,
			wvs.depends_on,
			wvs.condition,
			wvs.on_failure,
			wvs.payload,
			wvs.step_type,
			wvs.approval_timeout_secs,
			wvs.approval_approvers,
			wvs.retry_max_attempts,
			wvs.retry_backoff,
			wvs.retry_initial_delay_secs,
			wvs.retry_max_delay_secs,
			wvs.timeout_secs_override,
			wvs.output_transform,
			wvs.sub_workflow_id,
			wvs.max_nesting_depth,
			wvs.event_key,
			wvs.event_timeout_secs,
			wvs.event_notify_url,
			wvs.event_filter_expr,
			wvs.sleep_duration_secs,
			wvs.event_emit_key,
			wvs.concurrency_key,
			wvs.resource_class,
			wvs.cost_gate_threshold_microusd,
			wvs.cost_gate_timeout_secs,
			wvs.cost_gate_default_action,
			wvs.expected_duration_secs,
			wvs.stage_notifications,
			wvs.compensation_job_id,
			wvs.compensation_timeout_secs,
			wvs.created_at
		FROM workflow_version_steps wvs
		JOIN workflow_versions wv ON wv.id = wvs.workflow_version_id
		JOIN unnest($1::uuid[], $2::int[]) AS r(workflow_id, version)
		  ON wv.workflow_id = r.workflow_id AND wv.version = r.version
		WHERE wv.project_id = $3 AND `+liveProject("$3")+`
		ORDER BY wv.workflow_id ASC, wv.version ASC, wvs.created_at ASC`, workflowIDs, versions, projectID)
	if err != nil {
		return nil, fmt.Errorf("list steps by workflow versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var workflowID string
		var version int
		step, scanErr := scanWorkflowStep(prefixedScanner{target: rows, prefix: []any{&workflowID, &version}})
		if scanErr != nil {
			return nil, fmt.Errorf("list steps by workflow versions scan: %w", scanErr)
		}
		ref := WorkflowVersionRef{WorkflowID: workflowID, Version: version}
		steps[ref] = append(steps[ref], *step)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps by workflow versions rows: %w", err)
	}
	return steps, nil
}

// GetLatestWorkflowCanariesScoped reads the newest canary of each named
// workflow of the project, keyed by workflow ID. A workflow with no canary has
// no entry.
func (q *Queries) GetLatestWorkflowCanariesScoped(ctx context.Context, scope ProjectScope, workflowIDs []string) (map[string]*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestWorkflowCanariesScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get latest workflow canaries: %w", err)
	}
	workflowIDs = uniqueIDs(workflowIDs)
	canaries := make(map[string]*domain.CanaryDeployment, len(workflowIDs))
	if len(workflowIDs) == 0 {
		return canaries, nil
	}
	rows, err := q.db.Query(ctx, `SELECT DISTINCT ON (c.workflow_id) `+workflowCanaryColumns+`
		FROM canary_deployments c
		WHERE c.workflow_id = ANY($1::uuid[]) AND c.project_id = $2 AND `+liveProject("$2")+`
		ORDER BY c.workflow_id ASC, c.created_at DESC, c.id DESC`, workflowIDs, projectID)
	if err != nil {
		return nil, fmt.Errorf("get latest workflow canaries: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		canary, scanErr := scanWorkflowCanary(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("get latest workflow canaries scan: %w", scanErr)
		}
		canaries[canary.WorkflowID] = canary
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get latest workflow canaries rows: %w", err)
	}
	return canaries, nil
}

// GetWorkflowSnapshotsByIDsScoped reads the workflow snapshots of the project
// that exist among ids, keyed by ID. Duplicate, empty and unknown IDs have no
// entry.
func (q *Queries) GetWorkflowSnapshotsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.WorkflowSnapshot, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowSnapshotsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow snapshots by ids: %w", err)
	}
	ids = uniqueIDs(ids)
	snapshots := make(map[string]*domain.WorkflowSnapshot, len(ids))
	if len(ids) == 0 {
		return snapshots, nil
	}
	rows, err := q.db.Query(ctx, `
		SELECT id, workflow_id, version_id, version, definition, created_at
		FROM workflow_snapshots
		WHERE id = ANY($1::uuid[]) AND project_id = $2`, ids, projectID)
	if err != nil {
		return nil, fmt.Errorf("get workflow snapshots by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var snapshot domain.WorkflowSnapshot
		var definition []byte
		if scanErr := rows.Scan(&snapshot.ID, &snapshot.WorkflowID, &snapshot.VersionID,
			&snapshot.Version, &definition, &snapshot.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("get workflow snapshots by ids scan: %w", scanErr)
		}
		snapshot.Definition = json.RawMessage(definition)
		snapshots[snapshot.ID] = &snapshot
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get workflow snapshots by ids rows: %w", err)
	}
	return snapshots, nil
}

// ListStepRunsByWorkflowRunsScoped reads up to limit step runs of each named
// workflow run of the project, keyed by workflow run ID and ordered oldest
// first as ListStepRunsByWorkflowRunScoped lists them.
func (q *Queries) ListStepRunsByWorkflowRunsScoped(ctx context.Context, scope ProjectScope, workflowRunIDs []string, limit int) (map[string][]domain.WorkflowStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepRunsByWorkflowRunsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list step runs by workflow runs: %w", err)
	}
	workflowRunIDs = uniqueIDs(workflowRunIDs)
	stepRuns := make(map[string][]domain.WorkflowStepRun, len(workflowRunIDs))
	if len(workflowRunIDs) == 0 {
		return stepRuns, nil
	}
	if limit <= 0 {
		limit = 10000
	}
	for _, id := range workflowRunIDs {
		stepRuns[id] = make([]domain.WorkflowStepRun, 0, 4)
	}
	rows, err := q.db.Query(ctx, `
		SELECT id, workflow_run_id, workflow_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
		FROM (
			SELECT sr.id, sr.workflow_run_id, sr.workflow_step_id, sr.step_ref, sr.job_run_id,
			       sr.status, sr.deps_completed, sr.deps_required, sr.output, sr.error,
			       sr.started_at, sr.finished_at, sr.attempt, sr.created_at,
			       ROW_NUMBER() OVER (PARTITION BY sr.workflow_run_id ORDER BY sr.created_at ASC, sr.id ASC) AS rn
			FROM workflow_step_runs sr
			WHERE sr.workflow_run_id = ANY($1::uuid[]) AND `+stepRunOfProject("sr.", "$2")+`
		) ranked
		WHERE rn <= $3
		ORDER BY workflow_run_id ASC, created_at ASC, id ASC`, workflowRunIDs, projectID, limit)
	if err != nil {
		return nil, fmt.Errorf("list step runs by workflow runs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		sr, scanErr := scanWorkflowStepRun(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list step runs by workflow runs scan: %w", scanErr)
		}
		stepRuns[sr.WorkflowRunID] = append(stepRuns[sr.WorkflowRunID], *sr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list step runs by workflow runs rows: %w", err)
	}
	return stepRuns, nil
}

// CountRunningWorkflowRunsByIDsScoped returns how many runs of each named
// workflow of the project are running, keyed by workflow ID.
func (q *Queries) CountRunningWorkflowRunsByIDsScoped(ctx context.Context, scope ProjectScope, workflowIDs []string) (map[string]int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountRunningWorkflowRunsByIDsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("count running workflow runs by ids: %w", err)
	}
	workflowIDs = uniqueIDs(workflowIDs)
	counts := make(map[string]int, len(workflowIDs))
	if len(workflowIDs) == 0 {
		return counts, nil
	}
	for _, id := range workflowIDs {
		counts[id] = 0
	}
	rows, err := q.db.Query(ctx, `
		SELECT workflow_id, COUNT(*)
		FROM workflow_runs
		WHERE project_id = $1 AND workflow_id = ANY($2::uuid[]) AND status = 'running'
		GROUP BY workflow_id`, projectID, workflowIDs)
	if err != nil {
		return nil, fmt.Errorf("count running workflow runs by ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var workflowID string
		var count int
		if scanErr := rows.Scan(&workflowID, &count); scanErr != nil {
			return nil, fmt.Errorf("count running workflow runs by ids scan: %w", scanErr)
		}
		counts[workflowID] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("count running workflow runs by ids rows: %w", err)
	}
	return counts, nil
}

// GetWebhookSubscriptionScoped is GetWebhookSubscription for a subscription of
// the project. The row carries the signing secret.
func (q *Queries) GetWebhookSubscriptionScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WebhookSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWebhookSubscriptionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get webhook subscription: %w", err)
	}
	sub, err := scanWebhookSubscriptionByID(q.db.QueryRow(ctx, webhookSubscriptionSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWebhookSubscriptionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get webhook subscription: %w", err)
	}
	return sub, nil
}
