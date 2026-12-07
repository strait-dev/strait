package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

func (q *Queries) CreateWorkflowStep(ctx context.Context, step *domain.WorkflowStep) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowStep")
	defer span.End()

	if step.ID == "" {
		step.ID = uuid.Must(uuid.NewV7()).String()
	}
	if step.OnFailure == "" {
		step.OnFailure = domain.FailWorkflow
	}
	if step.StepType == "" {
		step.StepType = domain.WorkflowStepTypeJob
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
		INSERT INTO workflow_steps (
			id, workflow_id, job_id, step_ref, depends_on, condition, on_failure, payload,
			step_type, approval_timeout_secs, approval_approvers,
			retry_max_attempts, retry_backoff, retry_initial_delay_secs, retry_max_delay_secs,
			timeout_secs_override, output_transform,
			sub_workflow_id, max_nesting_depth,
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
		step.WorkflowID,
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
		dbscan.NilIfEmptyString(step.SubWorkflowID),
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
		return fmt.Errorf("create workflow step: %w", err)
	}

	return nil
}

func (q *Queries) ListStepsByWorkflow(ctx context.Context, workflowID string) ([]domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByWorkflow")
	defer span.End()

	return q.listStepsByWorkflow(ctx, workflowID, "")
}

// ListStepsByWorkflowScoped is ListStepsByWorkflow for a workflow of the project. The steps of a
// workflow of another project are not listed.
func (q *Queries) ListStepsByWorkflowScoped(ctx context.Context, scope ProjectScope, workflowID string) ([]domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStepsByWorkflowScoped")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow steps: %w", err)
	}
	return q.listStepsByWorkflow(ctx, workflowID, projectID)
}

// listStepsByWorkflow lists the steps of a workflow. A projectID holds the workflow to that project.
func (q *Queries) listStepsByWorkflow(ctx context.Context, workflowID, projectID string) ([]domain.WorkflowStep, error) {
	within := ""
	args := []any{workflowID}
	if projectID != "" {
		within = " AND w.project_id = $2 AND " + liveProject("$2")
		args = append(args, projectID)
	}
	query := `
		SELECT ws.id, ws.workflow_id, ws.job_id, ws.step_ref, ws.depends_on, ws.condition, ws.on_failure, ws.payload,
		       ws.step_type, ws.approval_timeout_secs, ws.approval_approvers,
		       ws.retry_max_attempts, ws.retry_backoff, ws.retry_initial_delay_secs, ws.retry_max_delay_secs,
		       ws.timeout_secs_override, ws.output_transform,
		       ws.sub_workflow_id, ws.max_nesting_depth,
		       ws.event_key, ws.event_timeout_secs, ws.event_notify_url, ws.event_filter_expr, ws.sleep_duration_secs, ws.event_emit_key,
		       ws.concurrency_key, ws.resource_class,
		       ws.cost_gate_threshold_microusd, ws.cost_gate_timeout_secs, ws.cost_gate_default_action,
		       ws.expected_duration_secs, ws.stage_notifications,
		       ws.compensation_job_id, ws.compensation_timeout_secs,
		       ws.created_at
		FROM workflow_steps ws
		JOIN workflows w ON w.id = ws.workflow_id
		WHERE ws.workflow_id = $1` + within + `
		ORDER BY ws.created_at ASC`

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow steps: %w", err)
	}
	defer rows.Close()

	steps := make([]domain.WorkflowStep, 0, 16)
	for rows.Next() {
		step, scanErr := scanWorkflowStep(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list workflow steps scan: %w", scanErr)
		}
		steps = append(steps, *step)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow steps rows: %w", err)
	}

	return steps, nil
}

func (q *Queries) GetWorkflowStep(ctx context.Context, id string) (*domain.WorkflowStep, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowStep")
	defer span.End()

	query := `
		SELECT ws.id, ws.workflow_id, ws.job_id, ws.step_ref, ws.depends_on, ws.condition, ws.on_failure, ws.payload,
		       ws.step_type, ws.approval_timeout_secs, ws.approval_approvers,
		       ws.retry_max_attempts, ws.retry_backoff, ws.retry_initial_delay_secs, ws.retry_max_delay_secs,
		       ws.timeout_secs_override, ws.output_transform,
		       ws.sub_workflow_id, ws.max_nesting_depth,
		       ws.event_key, ws.event_timeout_secs, ws.event_notify_url, ws.event_filter_expr, ws.sleep_duration_secs, ws.event_emit_key,
		       ws.concurrency_key, ws.resource_class,
		       ws.cost_gate_threshold_microusd, ws.cost_gate_timeout_secs, ws.cost_gate_default_action,
		       ws.expected_duration_secs, ws.stage_notifications,
		       ws.compensation_job_id, ws.compensation_timeout_secs,
		       ws.created_at
		FROM workflow_steps ws
		JOIN workflows w ON w.id = ws.workflow_id
		WHERE ws.id = $1`

	step, err := scanWorkflowStep(q.db.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrWorkflowStepNotFound
		}
		return nil, fmt.Errorf("get workflow step: %w", err)
	}

	return step, nil
}

func (q *Queries) DeleteStepsByWorkflow(ctx context.Context, workflowID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteStepsByWorkflow")
	defer span.End()

	query := `
		DELETE FROM workflow_steps ws
		WHERE ws.workflow_id = $1
		  AND EXISTS (SELECT 1 FROM workflows w WHERE w.id = ws.workflow_id)`

	if _, err := q.db.Exec(ctx, query, workflowID); err != nil {
		return fmt.Errorf("delete workflow steps by workflow: %w", err)
	}

	return nil
}

func scanWorkflowStep(scanner scanTarget) (*domain.WorkflowStep, error) {
	var step domain.WorkflowStep
	var jobID *string
	var dependsOn []string
	var condition []byte
	var onFailure string
	var payload []byte
	var stepType string
	var approvalApprovers []string
	var retryBackoff string
	var subWorkflowID *string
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
		&step.WorkflowID,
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
		&subWorkflowID,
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
	if jobID != nil {
		step.JobID = *jobID
	}
	step.OnFailure = domain.FailurePolicy(onFailure)
	step.StepType = domain.WorkflowStepType(stepType)
	step.ApprovalApprovers = approvalApprovers
	step.RetryBackoff = domain.RetryBackoffPolicy(retryBackoff)
	if condition != nil {
		step.Condition = json.RawMessage(condition)
	}
	if payload != nil {
		step.Payload = json.RawMessage(payload)
	}
	if subWorkflowID != nil {
		step.SubWorkflowID = *subWorkflowID
	}
	if eventKey != nil {
		step.EventKey = *eventKey
	}
	if eventNotifyURL != nil {
		step.EventNotifyURL = *eventNotifyURL
	}
	if eventFilterExpr != nil {
		step.EventFilterExpr = json.RawMessage(eventFilterExpr)
	}
	if eventEmitKey != nil {
		step.EventEmitKey = *eventEmitKey
	}
	if concurrencyKey != nil {
		step.ConcurrencyKey = *concurrencyKey
	}
	if resourceClass != nil {
		step.ResourceClass = *resourceClass
	}
	if step.ResourceClass == "" {
		step.ResourceClass = "small"
	}
	if costGateThreshold != nil {
		step.CostGateThresholdMicrousd = *costGateThreshold
	}
	if costGateTimeout != nil {
		step.CostGateTimeoutSecs = *costGateTimeout
	}
	if costGateDefaultAction != nil {
		step.CostGateDefaultAction = *costGateDefaultAction
	}
	if stageNotifications != nil {
		step.StageNotifications = json.RawMessage(stageNotifications)
	}
	if compensationJobID != nil {
		step.CompensationJobID = *compensationJobID
	}

	return &step, nil
}
