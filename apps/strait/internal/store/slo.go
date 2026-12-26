package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrSLOWindowTooLong marks an objective whose window is longer than its
// project keeps finished runs.
var ErrSLOWindowTooLong = errors.New("slo window is longer than the project's run retention")

// sloRetentionHours is how long the project of objective s keeps finished runs,
// in hours. It expects project_settings joined as ps and the default number of
// days as the parameter named by the argument.
func sloRetentionHours(defaultDaysParam string) string {
	return "24 * COALESCE(ps.retention_runs_days, " + defaultDaysParam + "::int)"
}

// sloOfItsProject holds for an objective s whose job is in the objective's own project. An objective that names
// a job of another project is neither read nor evaluated: its figures would be told to the wrong one.
const sloOfItsProject = `EXISTS (SELECT 1 FROM jobs j WHERE j.id = s.job_id AND j.project_id = s.project_id)`

func (q *Queries) CreateJobSLO(ctx context.Context, slo *domain.JobSLO) error {
	q = q.forRecord(ctx, slo.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobSLO")
	defer span.End()

	sql := `
		INSERT INTO job_slos (id, job_id, project_id, environment_id, metric, target, window_hours)
		SELECT $1, $2, $3, (SELECT j.environment_id FROM jobs j WHERE j.id = $2), $4, $5, $6::int
		FROM (SELECT 1) one
		LEFT JOIN project_settings ps ON ps.project_id = $3
		WHERE $6::int <= ` + sloRetentionHours("$7") + `
		RETURNING created_at
	`

	err := q.db.QueryRow(ctx, sql,
		slo.ID, slo.JobID, slo.ProjectID, slo.Metric, slo.Target, slo.WindowHours, domain.DefaultRunRetentionDays,
	).Scan(&slo.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("create job slo with window_hours %d: %w", slo.WindowHours, ErrSLOWindowTooLong)
	}
	if err != nil {
		return fmt.Errorf("create job slo: %w", err)
	}
	return nil
}

func (q *Queries) ListJobSLOs(ctx context.Context, jobID string) ([]domain.JobSLOStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobSLOs")
	defer span.End()

	sql := `
		SELECT s.id, s.job_id, s.project_id, s.metric, s.target, s.window_hours, s.created_at,
		       LEAST(s.window_hours, ` + sloRetentionHours("$2") + `),
		       e.current_value, e.budget_remaining, e.evaluated_at
		FROM job_slos s
		LEFT JOIN project_settings ps ON ps.project_id = s.project_id
		LEFT JOIN LATERAL (
			SELECT current_value, budget_remaining, evaluated_at
			FROM job_slo_evaluations
			WHERE slo_id = s.id
			ORDER BY evaluated_at DESC
			LIMIT 1
		) e ON true
		WHERE s.job_id = $1 AND ` + sloOfItsProject + `
		ORDER BY s.metric, s.window_hours
	`

	rows, err := q.db.Query(ctx, sql, jobID, domain.DefaultRunRetentionDays)
	if err != nil {
		return nil, fmt.Errorf("list job slos: %w", err)
	}
	defer rows.Close()

	var results []domain.JobSLOStatus
	for rows.Next() {
		var s domain.JobSLOStatus
		if err := rows.Scan(
			&s.ID, &s.JobID, &s.ProjectID, &s.Metric, &s.Target, &s.WindowHours, &s.CreatedAt,
			&s.EvaluationHours, &s.CurrentValue, &s.BudgetRemaining, &s.EvaluatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan job slo: %w", err)
		}
		results = append(results, s)
	}

	return results, rows.Err()
}

// ListJobSLOsByJobIDs reads the objectives of many jobs in one query, ordered by
// job and then as ListJobSLOs orders one job. Duplicate or unknown job IDs have
// no rows.
func (q *Queries) ListJobSLOsByJobIDs(ctx context.Context, jobIDs []string) ([]domain.JobSLOStatus, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobSLOsByJobIDs")
	defer span.End()

	jobIDs = lo.Compact(lo.Uniq(jobIDs))
	if len(jobIDs) == 0 {
		return nil, nil
	}
	sql := `
		SELECT s.id, s.job_id, s.project_id, s.metric, s.target, s.window_hours, s.created_at,
		       LEAST(s.window_hours, ` + sloRetentionHours("$2") + `),
		       e.current_value, e.budget_remaining, e.evaluated_at
		FROM job_slos s
		LEFT JOIN project_settings ps ON ps.project_id = s.project_id
		LEFT JOIN LATERAL (
			SELECT current_value, budget_remaining, evaluated_at
			FROM job_slo_evaluations
			WHERE slo_id = s.id
			ORDER BY evaluated_at DESC
			LIMIT 1
		) e ON true
		WHERE s.job_id = ANY($1::uuid[]) AND ` + sloOfItsProject + `
		ORDER BY s.job_id, s.metric, s.window_hours
	`
	rows, err := q.db.Query(ctx, sql, jobIDs, domain.DefaultRunRetentionDays)
	if err != nil {
		return nil, fmt.Errorf("list job slos by ids: %w", err)
	}
	defer rows.Close()
	var results []domain.JobSLOStatus
	for rows.Next() {
		var status domain.JobSLOStatus
		if err := rows.Scan(
			&status.ID, &status.JobID, &status.ProjectID, &status.Metric, &status.Target, &status.WindowHours, &status.CreatedAt,
			&status.EvaluationHours, &status.CurrentValue, &status.BudgetRemaining, &status.EvaluatedAt,
		); err != nil {
			return nil, fmt.Errorf("list job slos by ids: scan: %w", err)
		}
		results = append(results, status)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list job slos by ids: %w", err)
	}
	return results, nil
}

func (q *Queries) DeleteJobSLO(ctx context.Context, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobSLO")
	defer span.End()

	tag, err := q.db.Exec(ctx, `DELETE FROM job_slos WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete job slo: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("slo not found: %w", pgx.ErrNoRows)
	}
	return nil
}

func (q *Queries) GetJobSLO(ctx context.Context, id string) (*domain.JobSLO, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobSLO")
	defer span.End()

	const sql = `
		SELECT id, job_id, project_id, metric, target, window_hours, created_at
		FROM job_slos WHERE id = $1
	`

	var s domain.JobSLO
	err := q.db.QueryRow(ctx, sql, id).Scan(
		&s.ID, &s.JobID, &s.ProjectID, &s.Metric, &s.Target, &s.WindowHours, &s.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobSLONotFound
		}
		return nil, fmt.Errorf("get job slo: %w", err)
	}
	return &s, nil
}

func (q *Queries) ListAllJobSLOs(ctx context.Context) ([]domain.JobSLO, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListAllJobSLOs")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		SELECT s.id, s.job_id, s.project_id, s.metric, s.target, s.window_hours, s.created_at,
		       LEAST(s.window_hours, `+sloRetentionHours("$1")+`)
		FROM job_slos s
		LEFT JOIN project_settings ps ON ps.project_id = s.project_id
		WHERE `+sloOfItsProject, domain.DefaultRunRetentionDays)
	if err != nil {
		return nil, fmt.Errorf("list all job slos: %w", err)
	}
	defer rows.Close()

	var results []domain.JobSLO
	for rows.Next() {
		var s domain.JobSLO
		if err := rows.Scan(&s.ID, &s.JobID, &s.ProjectID, &s.Metric, &s.Target, &s.WindowHours, &s.CreatedAt,
			&s.EvaluationHours); err != nil {
			return nil, fmt.Errorf("scan job slo: %w", err)
		}
		results = append(results, s)
	}
	return results, rows.Err()
}

// TopicSLOBudgetWarning is the event of an objective whose error budget runs low. It is written with the
// evaluation that found it, and the relay tells the subscriptions that ask for it.
const TopicSLOBudgetWarning = domain.WebhookEventSLOBudgetWarning

// SLOBudgetWarning is the payload of a TopicSLOBudgetWarning event.
type SLOBudgetWarning struct {
	SLOID           string  `json:"slo_id"`
	JobID           string  `json:"job_id"`
	Metric          string  `json:"metric"`
	Target          float64 `json:"target"`
	CurrentValue    float64 `json:"current_value"`
	BudgetRemaining float64 `json:"budget_remaining"`
}

// RecordSLOEvaluation stores an evaluation of an objective of the project and, with warning, the event that its
// budget runs low. Both are written or neither is. The lock of the objective keeps its events in the order of
// its evaluations. It returns ErrJobSLONotFound when the project has no such objective on a job of its own.
func (q *Queries) RecordSLOEvaluation(ctx context.Context, scope ProjectScope, eval *domain.JobSLOEvaluation, warning *SLOBudgetWarning) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordSLOEvaluation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("record slo evaluation: %w", err)
	}
	var payload *string
	if warning != nil {
		encoded, err := json.Marshal(warning)
		if err != nil {
			return fmt.Errorf("record slo evaluation: marshal warning: %w", err)
		}
		payload = new(string(encoded))
	}
	tag, err := q.db.Exec(ctx, `
		WITH objective AS MATERIALIZED (
			SELECT s.id, s.project_id, s.environment_id
			FROM job_slos s
			JOIN jobs j ON j.id = s.job_id AND j.project_id = s.project_id
			WHERE s.id = $2 AND s.project_id = $6
			FOR NO KEY UPDATE OF s
		), warned AS (
			INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
			SELECT o.project_id, o.environment_id, $7, 'job_slo', o.id::text, $8::jsonb
			FROM objective o
			WHERE $8::jsonb IS NOT NULL
		)
		INSERT INTO job_slo_evaluations (id, slo_id, current_value, budget_remaining, evaluated_at)
		SELECT $1, o.id, $3, $4, $5 FROM objective o`,
		eval.ID, eval.SLOID, eval.CurrentValue, eval.BudgetRemaining, eval.EvaluatedAt, projectID, TopicSLOBudgetWarning, payload)
	if err != nil {
		return fmt.Errorf("record slo evaluation: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("record slo evaluation: %w", ErrJobSLONotFound)
	}
	return nil
}

// PruneSLOEvaluationsBefore deletes evaluations recorded before cutoff and
// returns how many rows it removed.
func (q *Queries) PruneSLOEvaluationsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PruneSLOEvaluationsBefore")
	defer span.End()

	const sql = `DELETE FROM job_slo_evaluations WHERE evaluated_at < $1`

	tag, err := q.db.Exec(ctx, sql, cutoff)
	if err != nil {
		return 0, fmt.Errorf("prune slo evaluations: %w", err)
	}
	return tag.RowsAffected(), nil
}
