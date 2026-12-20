package store

import (
	"context"
	"encoding/json"
	"fmt"

	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

func (q *Queries) CreatePipelineStepDecision(ctx context.Context, d *domain.PipelineStepDecision) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineStepDecision")
	defer span.End()

	if d.ID == "" {
		d.ID = domain.NewIDString()
	}

	err := q.db.QueryRow(ctx, `
		INSERT INTO pipeline_step_decisions (
			id, pipeline_run_id, step_run_id, step_ref,
			decision_type, decision, explanation, details
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING created_at`,
		d.ID,
		d.PipelineRunID,
		d.StepRunID,
		d.StepRef,
		d.DecisionType,
		d.Decision,
		d.Explanation,
		dbscan.NilIfEmptyRawMessage(d.Details),
	).Scan(&d.CreatedAt)
	if err != nil {
		return fmt.Errorf("create pipeline step decision: %w", err)
	}
	return nil
}

// CreatePipelineStepDecisions records many decisions in one statement. Their
// creation times differ by a microsecond so that paging by time skips none.
func (q *Queries) CreatePipelineStepDecisions(ctx context.Context, decisions []*domain.PipelineStepDecision) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineStepDecisions")
	defer span.End()

	n := len(decisions)
	ids, runs, stepRuns, refs := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	types, outcomes, explanations := make([]string, n), make([]string, n), make([]string, n)
	details := make([]*string, n)
	for i, d := range decisions {
		if d.ID == "" {
			d.ID = domain.NewIDString()
		}
		ids[i], runs[i], stepRuns[i], refs[i] = d.ID, d.PipelineRunID, d.StepRunID, d.StepRef
		types[i], outcomes[i], explanations[i] = d.DecisionType, d.Decision, d.Explanation
		if len(d.Details) > 0 {
			text := string(d.Details)
			details[i] = &text
		}
	}

	if _, err := q.db.Exec(ctx, `
		INSERT INTO pipeline_step_decisions (
			id, pipeline_run_id, step_run_id, step_ref,
			decision_type, decision, explanation, details, created_at
		)
		SELECT d.id, d.pipeline_run_id, d.step_run_id, d.step_ref,
		       d.decision_type, d.decision, d.explanation, d.details::jsonb,
		       statement_timestamp() + d.ord * INTERVAL '1 microsecond'
		  FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
		       WITH ORDINALITY AS d(id, pipeline_run_id, step_run_id, step_ref,
		                            decision_type, decision, explanation, details, ord)`,
		ids, runs, stepRuns, refs, types, outcomes, explanations, details,
	); err != nil {
		return fmt.Errorf("create pipeline step decisions: %w", err)
	}
	return nil
}

// ListPipelineStepDecisions returns the decisions about the steps of a pipeline run of the scope, the newest first. A
// scope of one environment leaves out the steps that ListStepRunsByPipelineRunScoped leaves out.
func (q *Queries) ListPipelineStepDecisions(ctx context.Context, scope TenantScope, pipelineRunID, stepRef, decisionType string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepDecision, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineStepDecisions")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline step decisions: %w", err)
	}
	if limit <= 0 {
		limit = 100
	}

	query := `
		SELECT ` + stepDecisionColumns + `
		FROM pipeline_step_decisions
		WHERE pipeline_run_id = $1 AND ` + stepRunOfProject("$1", "$2")
	args := sqlArgs{pipelineRunID, projectID}

	if environmentID != "" {
		query += ofStepRunInEnvironment("pipeline_step_decisions.step_run_id", args.add(environmentID))
	}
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
		return nil, fmt.Errorf("list pipeline step decisions: %w", err)
	}
	defer rows.Close()

	out := make([]domain.PipelineStepDecision, 0, limit)
	for rows.Next() {
		d, scanErr := scanStepDecision(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list pipeline step decisions scan: %w", scanErr)
		}
		out = append(out, *d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline step decisions rows: %w", err)
	}
	return out, nil
}

const stepDecisionColumns = "id, pipeline_run_id, step_run_id, step_ref, decision_type, decision, explanation, details, created_at"

func scanStepDecision(row scanTarget) (*domain.PipelineStepDecision, error) {
	var d domain.PipelineStepDecision
	var details []byte
	if err := row.Scan(&d.ID, &d.PipelineRunID, &d.StepRunID, &d.StepRef, &d.DecisionType, &d.Decision, &d.Explanation, &details, &d.CreatedAt); err != nil {
		return nil, err
	}
	if details != nil {
		d.Details = json.RawMessage(details)
	}
	return &d, nil
}
