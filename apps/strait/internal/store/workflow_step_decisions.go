package store

import (
	"context"
	"encoding/json"
	"fmt"

	"strait/internal/dbscan"
	"strait/internal/domain"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
)

func (q *Queries) CreateWorkflowStepDecision(ctx context.Context, d *domain.WorkflowStepDecision) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowStepDecision")
	defer span.End()

	if d.ID == "" {
		d.ID = uuid.Must(uuid.NewV7()).String()
	}

	err := q.db.QueryRow(ctx, `
		INSERT INTO workflow_step_decisions (
			id, workflow_run_id, step_run_id, step_ref,
			decision_type, decision, explanation, details
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING created_at`,
		d.ID,
		d.WorkflowRunID,
		d.StepRunID,
		d.StepRef,
		d.DecisionType,
		d.Decision,
		d.Explanation,
		dbscan.NilIfEmptyRawMessage(d.Details),
	).Scan(&d.CreatedAt)
	if err != nil {
		return fmt.Errorf("create workflow step decision: %w", err)
	}
	return nil
}

// CreateWorkflowStepDecisions records many decisions in one statement. Their
// creation times differ by a microsecond so that paging by time skips none.
func (q *Queries) CreateWorkflowStepDecisions(ctx context.Context, decisions []*domain.WorkflowStepDecision) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkflowStepDecisions")
	defer span.End()

	n := len(decisions)
	ids, runs, stepRuns, refs := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	types, outcomes, explanations := make([]string, n), make([]string, n), make([]string, n)
	details := make([]*string, n)
	for i, d := range decisions {
		if d.ID == "" {
			d.ID = uuid.Must(uuid.NewV7()).String()
		}
		ids[i], runs[i], stepRuns[i], refs[i] = d.ID, d.WorkflowRunID, d.StepRunID, d.StepRef
		types[i], outcomes[i], explanations[i] = d.DecisionType, d.Decision, d.Explanation
		if len(d.Details) > 0 {
			text := string(d.Details)
			details[i] = &text
		}
	}

	if _, err := q.db.Exec(ctx, `
		INSERT INTO workflow_step_decisions (
			id, workflow_run_id, step_run_id, step_ref,
			decision_type, decision, explanation, details, created_at
		)
		SELECT d.id, d.workflow_run_id, d.step_run_id, d.step_ref,
		       d.decision_type, d.decision, d.explanation, d.details::jsonb,
		       statement_timestamp() + d.ord * INTERVAL '1 microsecond'
		  FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
		       WITH ORDINALITY AS d(id, workflow_run_id, step_run_id, step_ref,
		                            decision_type, decision, explanation, details, ord)`,
		ids, runs, stepRuns, refs, types, outcomes, explanations, details,
	); err != nil {
		return fmt.Errorf("create workflow step decisions: %w", err)
	}
	return nil
}

func (q *Queries) ListWorkflowStepDecisions(ctx context.Context, workflowRunID, stepRef, decisionType string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepDecision, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowStepDecisions")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}

	query := `
		SELECT id, workflow_run_id, step_run_id, step_ref, decision_type, decision, explanation, details, created_at
		FROM workflow_step_decisions
		WHERE workflow_run_id = $1`
	args := sqlArgs{workflowRunID}

	if stepRef != "" {
		query += " AND step_ref = " + args.add(stepRef)
	}
	if decisionType != "" {
		query += " AND decision_type = " + args.add(decisionType)
	}
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow step decisions: %w", err)
	}
	defer rows.Close()

	out := make([]domain.WorkflowStepDecision, 0, limit)
	for rows.Next() {
		var d domain.WorkflowStepDecision
		var details []byte
		if scanErr := rows.Scan(&d.ID, &d.WorkflowRunID, &d.StepRunID, &d.StepRef, &d.DecisionType, &d.Decision, &d.Explanation, &details, &d.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("list workflow step decisions scan: %w", scanErr)
		}
		if details != nil {
			d.Details = json.RawMessage(details)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow step decisions rows: %w", err)
	}
	return out, nil
}
