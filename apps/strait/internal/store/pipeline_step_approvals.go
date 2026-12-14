package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

func (q *Queries) CreatePipelineStepApproval(ctx context.Context, approval *domain.PipelineStepApproval) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineStepApproval")
	defer span.End()

	query := `
		WITH created AS (
			INSERT INTO pipeline_step_approvals (
				id, pipeline_run_id, pipeline_step_run_id, approvers, status,
				approved_by, requested_at, approved_at, expires_at, error
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			RETURNING id, pipeline_run_id, status, expires_at
		),
		timer AS (` + timerInsert(`SELECT 'approval_timeout', c.id, r.project_id, r.environment_id, c.expires_at
			FROM created c JOIN pipeline_runs r ON r.id = c.pipeline_run_id
			WHERE c.status = 'pending' AND c.expires_at IS NOT NULL`) + `)
		SELECT 1 FROM created`

	if _, err := q.db.Exec(
		ctx,
		query,
		approval.ID,
		approval.PipelineRunID,
		approval.PipelineStepRunID,
		approval.Approvers,
		approval.Status,
		nilIfEmptyString(approval.ApprovedBy),
		approval.RequestedAt,
		approval.ApprovedAt,
		approval.ExpiresAt,
		nilIfEmptyString(approval.Error),
	); err != nil {
		return fmt.Errorf("create pipeline step approval: %w", err)
	}

	return nil
}

func (q *Queries) GetPipelineStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.PipelineStepApproval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepApprovalByStepRunID")
	defer span.End()

	return q.getPipelineStepApprovalByStepRunID(ctx, stepRunID, "")
}

// GetPipelineStepApprovalByStepRunIDScoped is GetPipelineStepApprovalByStepRunID for a step run of
// the project. An approval of another project is not found.
func (q *Queries) GetPipelineStepApprovalByStepRunIDScoped(ctx context.Context, scope ProjectScope, stepRunID string) (*domain.PipelineStepApproval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineStepApprovalByStepRunIDScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline step approval: %w", err)
	}
	return q.getPipelineStepApprovalByStepRunID(ctx, stepRunID, projectID)
}

// getPipelineStepApprovalByStepRunID reads the approval of a step run. A projectID holds it to that
// project.
func (q *Queries) getPipelineStepApprovalByStepRunID(ctx context.Context, stepRunID, projectID string) (*domain.PipelineStepApproval, error) {
	args := sqlArgs{stepRunID}
	query := `
		SELECT id, pipeline_run_id, pipeline_step_run_id, approvers, status,
		       approved_by, requested_at, approved_at, expires_at, error
		FROM pipeline_step_approvals
		WHERE pipeline_step_run_id = $1`
	if projectID != "" {
		query += " AND " + stepRunOfProject("pipeline_run_id", args.add(projectID))
	}

	approval, err := scanPipelineStepApproval(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, err
	}
	return approval, nil
}

func (q *Queries) UpdatePipelineStepApproval(
	ctx context.Context,
	id string,
	status string,
	approvedBy string,
	approvedAt *time.Time,
	errMsg string,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdatePipelineStepApproval")
	defer span.End()

	query := `
		UPDATE pipeline_step_approvals
		SET status = $1,
		    approved_by = $2,
		    approved_at = $3,
		    error = $4
		WHERE id = $5 AND status = 'pending'`

	tag, err := q.db.Exec(
		ctx,
		query,
		status,
		nilIfEmptyString(approvedBy),
		approvedAt,
		nilIfEmptyString(errMsg),
		id,
	)
	if err != nil {
		return fmt.Errorf("update pipeline step approval: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var existingStatus string
		statusErr := q.db.QueryRow(ctx, `SELECT status FROM pipeline_step_approvals WHERE id = $1`, id).Scan(&existingStatus)
		if errors.Is(statusErr, pgx.ErrNoRows) {
			return ErrPipelineStepRunNotFound
		}
		if statusErr != nil {
			return fmt.Errorf("update pipeline step approval status check: %w", statusErr)
		}
		return fmt.Errorf("%w: pipeline step approval %s already %s", ErrRunConflict, id, existingStatus)
	}

	return nil
}

func (q *Queries) ListApprovalsPastReminderPoint(ctx context.Context) ([]domain.PipelineStepApproval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListApprovalsPastReminderPoint")
	defer span.End()

	query := `
		SELECT id, pipeline_run_id, pipeline_step_run_id, approvers, status,
		       approved_by, requested_at, approved_at, expires_at, error
		FROM pipeline_step_approvals
		WHERE status = 'pending'
		  AND expires_at IS NOT NULL
		  AND expires_at > NOW()
		  AND NOW() >= requested_at + (expires_at - requested_at) * 0.5
		ORDER BY expires_at ASC
		LIMIT 1000`

	rows, err := q.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list approvals past reminder point: %w", err)
	}
	defer rows.Close()

	approvals := make([]domain.PipelineStepApproval, 0, 8)
	for rows.Next() {
		approval, scanErr := scanPipelineStepApproval(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan approval past reminder point: %w", scanErr)
		}
		approvals = append(approvals, *approval)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list approvals past reminder point rows: %w", err)
	}

	return approvals, nil
}

func (q *Queries) GetStepRunByPipelineRunAndRef(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetStepRunByPipelineRunAndRef")
	defer span.End()

	query := `
		SELECT id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status,
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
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
		       deps_completed, deps_required, output, error, started_at, finished_at, attempt, created_at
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

func scanPipelineStepApproval(scanner scanTarget) (*domain.PipelineStepApproval, error) {
	var approval domain.PipelineStepApproval
	var approvedBy *string
	var errText *string

	err := scanner.Scan(
		&approval.ID,
		&approval.PipelineRunID,
		&approval.PipelineStepRunID,
		&approval.Approvers,
		&approval.Status,
		&approvedBy,
		&approval.RequestedAt,
		&approval.ApprovedAt,
		&approval.ExpiresAt,
		&errText,
	)
	if err != nil {
		return nil, err
	}
	if approvedBy != nil {
		approval.ApprovedBy = *approvedBy
	}
	if errText != nil {
		approval.Error = *errText
	}

	return &approval, nil
}

// ApprovalStats contains aggregate statistics for pipeline step approvals.
type ApprovalStats struct {
	TotalRequested      int     `json:"total_requested"`
	TotalApproved       int     `json:"total_approved"`
	TotalTimedOut       int     `json:"total_timed_out"`
	TotalPending        int     `json:"total_pending"`
	AvgApprovalTimeSecs float64 `json:"avg_approval_time_secs"`
}

// GetApprovalStatsScoped counts the approvals of the project's pipeline runs requested in the
// window. A soft-deleted project counts none.
func (q *Queries) GetApprovalStatsScoped(ctx context.Context, scope ProjectScope, from, to time.Time) (*ApprovalStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApprovalStatsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approval stats: %w", err)
	}

	query := `
		SELECT
			COUNT(*) AS total_requested,
			COUNT(*) FILTER (WHERE a.status = 'approved') AS total_approved,
			COUNT(*) FILTER (WHERE a.status = 'timed_out') AS total_timed_out,
			COUNT(*) FILTER (WHERE a.status = 'pending') AS total_pending,
			COALESCE(AVG(EXTRACT(EPOCH FROM (a.approved_at - a.requested_at)))
				FILTER (WHERE a.status = 'approved' AND a.approved_at IS NOT NULL), 0) AS avg_approval_time_secs
		FROM pipeline_step_approvals a
		JOIN pipeline_runs wr ON a.pipeline_run_id = wr.id
		WHERE wr.project_id = $1 AND ` + liveProject("$1") + `
		  AND a.requested_at >= $2
		  AND a.requested_at < $3`

	var stats ApprovalStats
	err = q.db.QueryRow(ctx, query, projectID, from, to).Scan(
		&stats.TotalRequested,
		&stats.TotalApproved,
		&stats.TotalTimedOut,
		&stats.TotalPending,
		&stats.AvgApprovalTimeSecs,
	)
	if err != nil {
		return nil, fmt.Errorf("get approval stats: %w", err)
	}

	return &stats, nil
}

func nilIfEmptyString(v string) any {
	if v == "" {
		return nil
	}
	return v
}
