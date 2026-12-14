package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

//nolint:maintidx // One insert with a parameter per column.
func (q *Queries) CreatePipelineStep(ctx context.Context, step *domain.PipelineStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineStep")
	defer span.End()

	if step.ID == "" {
		step.ID = uuid.Must(uuid.NewV7()).String()
	}
	if step.OnFailure == "" {
		step.OnFailure = domain.FailPipeline
	}
	if step.StepType == "" {
		step.StepType = domain.PipelineStepTypeJob
	}
	if step.RetryBackoff == "" {
		step.RetryBackoff = domain.RetryBackoffExponential
	}
	if step.DependsOn == nil {
		step.DependsOn = []string{}
	}
	if step.ApprovalApprovers == nil {
		step.ApprovalApprovers = []string{}
	}
	if step.ResourceClass == "" {
		step.ResourceClass = "small"
	}

	query := `
		INSERT INTO pipeline_steps (
			id, pipeline_id, job_id, step_ref, depends_on, condition, on_failure, payload,
			step_type, approval_timeout_secs, approval_approvers,
			retry_max_attempts, retry_backoff, retry_initial_delay_secs, retry_max_delay_secs,
			timeout_secs_override, output_transform,
			sub_pipeline_id, max_nesting_depth,
			event_key, event_timeout_secs, event_notify_url, sleep_duration_secs, event_emit_key,
			concurrency_key, resource_class,
			cost_gate_threshold_microusd, cost_gate_timeout_secs, cost_gate_default_action,
			expected_duration_secs, stage_notifications,
			compensation_job_id, compensation_timeout_secs,
			event_filter_expr
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34)
		RETURNING created_at`

	err := q.db.QueryRow(
		ctx,
		query,
		step.ID,
		step.PipelineID,
		dbscan.NilIfEmptyString(step.JobID),
		step.StepRef,
		step.DependsOn,
		dbscan.NilIfEmptyRawMessage(step.Condition),
		string(step.OnFailure),
		dbscan.NilIfEmptyRawMessage(step.Payload),
		string(step.StepType),
		step.ApprovalTimeoutSecs,
		step.ApprovalApprovers,
		step.RetryMaxAttempts,
		string(step.RetryBackoff),
		step.RetryInitialDelaySecs,
		step.RetryMaxDelaySecs,
		step.TimeoutSecsOverride,
		step.OutputTransform,
		dbscan.NilIfEmptyString(step.SubPipelineID),
		step.MaxNestingDepth,
		dbscan.NilIfEmptyString(step.EventKey),
		step.EventTimeoutSecs,
		dbscan.NilIfEmptyString(step.EventNotifyURL),
		step.SleepDurationSecs,
		dbscan.NilIfEmptyString(step.EventEmitKey),
		step.ConcurrencyKey,
		step.ResourceClass,
		dbscan.NilIfZeroInt64(step.CostGateThresholdMicrousd),
		dbscan.NilIfZeroInt(step.CostGateTimeoutSecs),
		dbscan.NilIfEmptyString(step.CostGateDefaultAction),
		step.ExpectedDurationSecs,
		dbscan.NilIfEmptyRawMessage(step.StageNotifications),
		dbscan.NilIfEmptyString(step.CompensationJobID),
		step.CompensationTimeoutSecs,
		dbscan.NilIfEmptyRawMessage(step.EventFilterExpr),
	).Scan(&step.CreatedAt)
	if err != nil {
		return fmt.Errorf("create pipeline step: %w", err)
	}

	return nil
}

func (q *Queries) ListStepsByPipeline(ctx context.Context, pipelineID string) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipeline")
	defer span.End()

	return q.listStepsByPipeline(ctx, pipelineID, "")
}

// ListStepsByPipelineScoped is ListStepsByPipeline for a pipeline of the project. The steps of a
// pipeline of another project are not listed.
func (q *Queries) ListStepsByPipelineScoped(ctx context.Context, scope ProjectScope, pipelineID string) ([]domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByPipelineScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	return q.listStepsByPipeline(ctx, pipelineID, projectID)
}

// listStepsByPipeline lists the steps of a pipeline. A projectID holds the pipeline to that project.
func (q *Queries) listStepsByPipeline(ctx context.Context, pipelineID, projectID string) ([]domain.PipelineStep, error) {
	within := ""
	args := []any{pipelineID}
	if projectID != "" {
		within = " AND w.project_id = $2 AND " + liveProject("$2")
		args = append(args, projectID)
	}
	query := `
		SELECT ws.id, ws.pipeline_id, ws.job_id, ws.step_ref, ws.depends_on, ws.condition, ws.on_failure, ws.payload,
		       ws.step_type, ws.approval_timeout_secs, ws.approval_approvers,
		       ws.retry_max_attempts, ws.retry_backoff, ws.retry_initial_delay_secs, ws.retry_max_delay_secs,
		       ws.timeout_secs_override, ws.output_transform,
		       ws.sub_pipeline_id, ws.max_nesting_depth,
		       ws.event_key, ws.event_timeout_secs, ws.event_notify_url, ws.event_filter_expr, ws.sleep_duration_secs, ws.event_emit_key,
		       ws.concurrency_key, ws.resource_class,
		       ws.cost_gate_threshold_microusd, ws.cost_gate_timeout_secs, ws.cost_gate_default_action,
		       ws.expected_duration_secs, ws.stage_notifications,
		       ws.compensation_job_id, ws.compensation_timeout_secs,
		       ws.created_at
		FROM pipeline_steps ws
		JOIN pipelines w ON w.id = ws.pipeline_id
		WHERE ws.pipeline_id = $1` + within + `
		ORDER BY ws.created_at ASC`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline steps: %w", err)
	}
	defer rows.Close()

	steps := make([]domain.PipelineStep, 0, 16)
	for rows.Next() {
		step, scanErr := scanPipelineStep(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline steps scan: %w", scanErr)
		}
		steps = append(steps, *step)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline steps rows: %w", err)
	}

	return steps, nil
}

func (q *Queries) GetPipelineStep(ctx context.Context, id string) (*domain.PipelineStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStep")
	defer span.End()

	query := `
		SELECT ws.id, ws.pipeline_id, ws.job_id, ws.step_ref, ws.depends_on, ws.condition, ws.on_failure, ws.payload,
		       ws.step_type, ws.approval_timeout_secs, ws.approval_approvers,
		       ws.retry_max_attempts, ws.retry_backoff, ws.retry_initial_delay_secs, ws.retry_max_delay_secs,
		       ws.timeout_secs_override, ws.output_transform,
		       ws.sub_pipeline_id, ws.max_nesting_depth,
		       ws.event_key, ws.event_timeout_secs, ws.event_notify_url, ws.event_filter_expr, ws.sleep_duration_secs, ws.event_emit_key,
		       ws.concurrency_key, ws.resource_class,
		       ws.cost_gate_threshold_microusd, ws.cost_gate_timeout_secs, ws.cost_gate_default_action,
		       ws.expected_duration_secs, ws.stage_notifications,
		       ws.compensation_job_id, ws.compensation_timeout_secs,
		       ws.created_at
		FROM pipeline_steps ws
		JOIN pipelines w ON w.id = ws.pipeline_id
		WHERE ws.id = $1`

	step, err := scanPipelineStep(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineStepNotFound
		}
		return nil, fmt.Errorf("get pipeline step: %w", err)
	}

	return step, nil
}

func (q *Queries) DeleteStepsByPipeline(ctx context.Context, pipelineID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteStepsByPipeline")
	defer span.End()

	query := `
		DELETE FROM pipeline_steps ws
		WHERE ws.pipeline_id = $1
		  AND EXISTS (SELECT 1 FROM pipelines w WHERE w.id = ws.pipeline_id)`

	if _, err := q.db.Exec(ctx, query, pipelineID); err != nil {
		return fmt.Errorf("delete pipeline steps by pipeline: %w", err)
	}

	return nil
}

//nolint:maintidx // One variable and one destination per column of the row.
func scanPipelineStep(scanner scanTarget) (*domain.PipelineStep, error) {
	var step domain.PipelineStep
	var jobID *string
	var dependsOn []string
	var condition []byte
	var onFailure string
	var payload []byte
	var stepType string
	var approvalApprovers []string
	var retryBackoff string
	var subPipelineID *string
	var eventKey *string
	var eventNotifyURL *string
	var eventEmitKey *string
	var concurrencyKey *string
	var resourceClass *string
	var costGateThreshold *int64
	var costGateTimeout *int
	var costGateDefaultAction *string
	var stageNotifications []byte
	var eventFilterExpr []byte
	var compensationJobID *string

	err := scanner.Scan(
		&step.ID,
		&step.PipelineID,
		&jobID,
		&step.StepRef,
		&dependsOn,
		&condition,
		&onFailure,
		&payload,
		&stepType,
		&step.ApprovalTimeoutSecs,
		&approvalApprovers,
		&step.RetryMaxAttempts,
		&retryBackoff,
		&step.RetryInitialDelaySecs,
		&step.RetryMaxDelaySecs,
		&step.TimeoutSecsOverride,
		&step.OutputTransform,
		&subPipelineID,
		&step.MaxNestingDepth,
		&eventKey,
		&step.EventTimeoutSecs,
		&eventNotifyURL,
		&eventFilterExpr,
		&step.SleepDurationSecs,
		&eventEmitKey,
		&concurrencyKey,
		&resourceClass,
		&costGateThreshold,
		&costGateTimeout,
		&costGateDefaultAction,
		&step.ExpectedDurationSecs,
		&stageNotifications,
		&compensationJobID,
		&step.CompensationTimeoutSecs,
		&step.CreatedAt,
	)
	if err != nil {
		return nil, err
	}

	step.DependsOn = dependsOn
	step.JobID = lo.FromPtr(jobID)
	step.OnFailure = domain.FailurePolicy(onFailure)
	step.StepType = domain.PipelineStepType(stepType)
	step.ApprovalApprovers = approvalApprovers
	step.RetryBackoff = domain.RetryBackoffPolicy(retryBackoff)
	step.Condition = condition
	step.Payload = payload
	step.SubPipelineID = lo.FromPtr(subPipelineID)
	step.EventKey = lo.FromPtr(eventKey)
	step.EventNotifyURL = lo.FromPtr(eventNotifyURL)
	step.EventFilterExpr = eventFilterExpr
	step.EventEmitKey = lo.FromPtr(eventEmitKey)
	step.ConcurrencyKey = lo.FromPtr(concurrencyKey)
	step.ResourceClass = lo.FromPtr(resourceClass)
	if step.ResourceClass == "" {
		step.ResourceClass = "small"
	}
	step.CostGateThresholdMicrousd = lo.FromPtr(costGateThreshold)
	step.CostGateTimeoutSecs = lo.FromPtr(costGateTimeout)
	step.CostGateDefaultAction = lo.FromPtr(costGateDefaultAction)
	step.StageNotifications = stageNotifications
	step.CompensationJobID = lo.FromPtr(compensationJobID)

	return &step, nil
}
