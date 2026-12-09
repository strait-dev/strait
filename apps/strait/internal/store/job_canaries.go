package store

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

const jobCanaryColumns = `c.id, c.job_id, c.project_id, c.source_version, c.target_version,
	c.traffic_pct, c.status, c.created_at, c.updated_at, c.completed_at`

func scanJobCanary(row pgx.Row) (*domain.CanaryDeployment, error) {
	var canary domain.CanaryDeployment
	err := row.Scan(&canary.ID, &canary.JobID, &canary.ProjectID, &canary.SourceVersion, &canary.TargetVersion,
		&canary.TrafficPct, &canary.Status, &canary.CreatedAt, &canary.UpdatedAt, &canary.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrCanaryNotFound
	}
	if err != nil {
		return nil, err
	}
	return &canary, nil
}

// CreateJobCanary starts splitting the new runs of a job between canary.SourceVersion and
// canary.TargetVersion, which has to be the job's current version. It returns
// ErrJobVersionNotFound when the job has no such pair, and ErrCanaryAlreadyActive when the job
// has a running canary.
func (q *Queries) CreateJobCanary(ctx context.Context, scope ProjectScope, canary *domain.CanaryDeployment) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobCanary")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create job canary: %w", err)
	}
	created, err := scanJobCanary(q.db.QueryRow(ctx, `
		INSERT INTO canary_deployments AS c (job_id, project_id, source_version, target_version, traffic_pct, status)
		SELECT j.id, j.project_id, v.version, j.version, $5::int, 'active'
		FROM jobs j
		JOIN job_versions v ON v.job_id = j.id AND v.version = $3::int
		WHERE j.id = $1::uuid AND j.project_id = $2::uuid AND j.version = $4::int AND v.version <> j.version
		ON CONFLICT DO NOTHING
		RETURNING `+jobCanaryColumns,
		canary.JobID, projectID, canary.SourceVersion, canary.TargetVersion, canary.TrafficPct))
	switch {
	case errors.Is(err, ErrCanaryNotFound):
		// No row is either a pair the job lacks or a second active canary, which
		// is skipped instead of raising a unique violation that would abort the
		// request transaction.
		var pairExists bool
		if existsErr := q.db.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM jobs j
				JOIN job_versions v ON v.job_id = j.id AND v.version = $3::int
				WHERE j.id = $1::uuid AND j.project_id = $2::uuid AND j.version = $4::int AND v.version <> j.version
			)`,
			canary.JobID, projectID, canary.SourceVersion, canary.TargetVersion).Scan(&pairExists); existsErr != nil {
			return fmt.Errorf("create job canary: %w", existsErr)
		}
		if pairExists {
			return ErrCanaryAlreadyActive
		}
		return ErrJobVersionNotFound
	case err != nil:
		return fmt.Errorf("create job canary: %w", err)
	}
	*canary = *created
	return nil
}

// GetLatestJobCanary returns the newest canary of a job, running or ended. A rolled back one
// still keeps new runs on its source version until the job is edited.
func (q *Queries) GetLatestJobCanary(ctx context.Context, scope ProjectScope, jobID string) (*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestJobCanary")
	defer span.End()

	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get job canary: %w", err)
	}
	canary, err := scanJobCanary(q.db.QueryRow(ctx, `SELECT `+jobCanaryColumns+`
		FROM canary_deployments c
		WHERE c.job_id = $1::uuid AND c.project_id = $2::uuid
		ORDER BY c.created_at DESC, c.id DESC LIMIT 1`, jobID, projectID))
	if err != nil {
		return nil, fmt.Errorf("get job canary: %w", err)
	}
	return canary, nil
}

// SetJobCanaryTraffic moves the split of a job's running canary. At 100 percent the canary is
// completed.
func (q *Queries) SetJobCanaryTraffic(ctx context.Context, scope ProjectScope, jobID string, trafficPct int) (*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetJobCanaryTraffic")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("set job canary traffic: %w", err)
	}
	canary, err := scanJobCanary(q.db.QueryRow(ctx, `
		UPDATE canary_deployments c SET
			traffic_pct = $3::int, updated_at = now(),
			status = CASE WHEN $3::int >= 100 THEN 'completed' ELSE c.status END,
			completed_at = CASE WHEN $3::int >= 100 THEN now() END
		WHERE c.job_id = $1::uuid AND c.project_id = $2::uuid AND c.status = 'active'
		RETURNING `+jobCanaryColumns, jobID, projectID, trafficPct))
	if err != nil {
		return nil, fmt.Errorf("set job canary traffic: %w", err)
	}
	return canary, nil
}

// RollBackJobCanary ends a job's running canary in favor of its source version.
func (q *Queries) RollBackJobCanary(ctx context.Context, scope ProjectScope, jobID string) (*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RollBackJobCanary")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("roll back job canary: %w", err)
	}
	canary, err := scanJobCanary(q.db.QueryRow(ctx, `
		UPDATE canary_deployments c SET
			traffic_pct = 0, status = 'rolled_back', updated_at = now(), completed_at = now()
		WHERE c.job_id = $1::uuid AND c.project_id = $2::uuid AND c.status = 'active'
		RETURNING `+jobCanaryColumns, jobID, projectID))
	if err != nil {
		return nil, fmt.Errorf("roll back job canary: %w", err)
	}
	return canary, nil
}
