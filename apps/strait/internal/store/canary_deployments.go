package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrCanaryNotFound is returned when no active canary deployment exists for a pipeline.
var ErrCanaryNotFound = domain.ErrCanaryNotFound

// ErrCanaryAlreadyActive is returned when attempting to create a canary for a pipeline that already has one.
var ErrCanaryAlreadyActive = errors.New("an active canary deployment already exists for this pipeline")

// CreateCanaryDeployment starts a canary between two versions of a pipeline. New runs can then start with
// either, so both are held to the rule against loops.
func (q *Queries) CreateCanaryDeployment(ctx context.Context, canary *domain.CanaryDeployment) error {
	q = q.forRecord(ctx, canary.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateCanaryDeployment")
	defer span.End()

	var routed []domain.PipelineStep
	for _, version := range []int{canary.SourceVersion, canary.TargetVersion} {
		steps, err := q.listSteps(ctx, canary.PipelineID, version, "")
		if err != nil {
			return fmt.Errorf("create canary deployment: %w", err)
		}
		routed = append(routed, steps...)
	}
	if len(subPipelinesOf(routed)) == 0 {
		return q.createCanaryDeployment(ctx, canary)
	}
	return q.withTxInheritKeys(ctx, func(tx *Queries) error {
		if err := tx.lockPipelineGraph(ctx, canary.ProjectID, routed); err != nil {
			return fmt.Errorf("create canary deployment: %w", err)
		}
		if err := tx.checkPipelineLoop(ctx, canary.ProjectID, canary.PipelineID, subPipelinesOf(routed)); err != nil {
			return fmt.Errorf("create canary deployment: %w", err)
		}
		return tx.createCanaryDeployment(ctx, canary)
	})
}

func (q *Queries) createCanaryDeployment(ctx context.Context, canary *domain.CanaryDeployment) error {
	if canary.ID == "" {
		canary.ID = uuid.Must(uuid.NewV7()).String()
	}

	query := `
		INSERT INTO canary_deployments (
			id, pipeline_id, project_id, source_version, target_version,
			traffic_pct, status, auto_promote_config, environment_id
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8,
			COALESCE((SELECT w.environment_id FROM pipelines w WHERE w.id = $2), NULLIF($9::text, '')::uuid))
		RETURNING created_at, updated_at`

	err := q.db.QueryRow(ctx, query,
		canary.ID,
		canary.PipelineID,
		canary.ProjectID,
		canary.SourceVersion,
		canary.TargetVersion,
		canary.TrafficPct,
		canary.Status,
		canary.AutoPromote,
		callerEnvironment(ctx),
	).Scan(&canary.CreatedAt, &canary.UpdatedAt)
	if err != nil {
		if violatesUnique(err, pipelineCanaryActiveIndex) {
			return refusedAs(ErrCanaryAlreadyActive, err)
		}
		return fmt.Errorf("create canary deployment: %w", err)
	}

	return nil
}

// GetActiveCanaryDeployment returns the active canary of a pipeline of the
// scope's project.
func (q *Queries) GetActiveCanaryDeployment(ctx context.Context, scope ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetActiveCanaryDeployment")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get active canary deployment: %w", err)
	}

	query := `
		SELECT id, pipeline_id, project_id, source_version, target_version,
		       traffic_pct, status, auto_promote_config, created_at, updated_at, completed_at
		FROM canary_deployments
		WHERE pipeline_id = $1 AND project_id = $2 AND status = 'active'
		  AND ` + liveProject("$2") + `
		LIMIT 1`

	var canary domain.CanaryDeployment
	err = q.db.QueryRow(ctx, query, pipelineID, projectID).Scan(
		&canary.ID,
		&canary.PipelineID,
		&canary.ProjectID,
		&canary.SourceVersion,
		&canary.TargetVersion,
		&canary.TrafficPct,
		&canary.Status,
		&canary.AutoPromote,
		&canary.CreatedAt,
		&canary.UpdatedAt,
		&canary.CompletedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrCanaryNotFound
		}
		return nil, fmt.Errorf("get active canary deployment: %w", err)
	}

	return &canary, nil
}

// UpdateCanaryDeploymentTraffic moves the traffic share of the active canary of
// a pipeline of the scope's project.
func (q *Queries) UpdateCanaryDeploymentTraffic(ctx context.Context, scope ProjectScope, pipelineID string, trafficPct int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateCanaryDeploymentTraffic")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update canary traffic: %w", err)
	}

	query := `
		UPDATE canary_deployments
		SET traffic_pct = $1, updated_at = NOW()
		WHERE pipeline_id = $2 AND project_id = $3 AND status = 'active'
		  AND ` + liveProject("$3")

	tag, err := q.db.Exec(ctx, query, trafficPct, pipelineID, projectID)
	if err != nil {
		return fmt.Errorf("update canary traffic: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrCanaryNotFound
	}

	return nil
}

// CompleteCanaryDeployment ends the active canary of a pipeline of the scope's
// project. A rollback also takes the target's traffic to zero.
func (q *Queries) CompleteCanaryDeployment(ctx context.Context, scope ProjectScope, pipelineID, status string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CompleteCanaryDeployment")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("complete canary deployment: %w", err)
	}

	now := time.Now()
	query := `
		UPDATE canary_deployments
		SET status = $1, completed_at = $2, updated_at = NOW(),
		    traffic_pct = CASE WHEN $1 = 'rolled_back' THEN 0 ELSE traffic_pct END
		WHERE pipeline_id = $3 AND project_id = $4 AND status = 'active'
		  AND ` + liveProject("$4")

	tag, err := q.db.Exec(ctx, query, status, now, pipelineID, projectID)
	if err != nil {
		return fmt.Errorf("complete canary deployment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrCanaryNotFound
	}

	return nil
}

const pipelineCanaryColumns = `c.id, c.pipeline_id, c.project_id, c.source_version, c.target_version,
	c.traffic_pct, c.status, c.auto_promote_config, c.created_at, c.updated_at, c.completed_at`

func scanPipelineCanary(row pgx.Row) (*domain.CanaryDeployment, error) {
	var canary domain.CanaryDeployment
	if err := row.Scan(&canary.ID, &canary.PipelineID, &canary.ProjectID, &canary.SourceVersion, &canary.TargetVersion,
		&canary.TrafficPct, &canary.Status, &canary.AutoPromote, &canary.CreatedAt, &canary.UpdatedAt, &canary.CompletedAt); err != nil {
		return nil, err
	}
	return &canary, nil
}

// GetLatestPipelineCanary returns the newest canary of a pipeline of the scope's
// project, running or ended. A rolled back one still decides which version new
// runs get, see domain.CanaryDeployment.Routes.
func (q *Queries) GetLatestPipelineCanary(ctx context.Context, scope ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetLatestPipelineCanary")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get latest pipeline canary: %w", err)
	}
	canary, err := scanPipelineCanary(q.db.QueryRow(ctx, `SELECT `+pipelineCanaryColumns+`
		FROM canary_deployments c
		WHERE c.pipeline_id = $1 AND c.project_id = $2 AND `+liveProject("$2")+`
		ORDER BY c.created_at DESC, c.id DESC
		LIMIT 1`, pipelineID, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrCanaryNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get latest pipeline canary: %w", err)
	}
	return canary, nil
}

// ListDueCanaryDeployments returns the active pipeline canaries with auto
// promotion on whose last change is at least their interval old, and never
// younger than floor.
func (q *Queries) ListDueCanaryDeployments(ctx context.Context, system SystemScope, floor time.Duration) ([]domain.CanaryDeployment, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDueCanaryDeployments")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list due canary deployments: %w", err)
	}
	rows, err := q.db.Query(ctx, `SELECT `+pipelineCanaryColumns+`
		FROM canary_deployments c
		WHERE c.status = 'active' AND c.pipeline_id IS NOT NULL
		  AND c.auto_promote_config->>'enabled' = 'true'
		  AND c.updated_at <= NOW() - make_interval(secs => GREATEST(
		      COALESCE((c.auto_promote_config->>'interval')::float8, 0) / 1e9, $1::float8))
		  AND `+liveProject("c.project_id")+`
		ORDER BY c.updated_at`, floor.Seconds())
	if err != nil {
		return nil, fmt.Errorf("list due canary deployments: %w", err)
	}
	defer rows.Close()

	var canaries []domain.CanaryDeployment
	for rows.Next() {
		canary, err := scanPipelineCanary(rows)
		if err != nil {
			return nil, fmt.Errorf("list due canary deployments scan: %w", err)
		}
		canaries = append(canaries, *canary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list due canary deployments rows: %w", err)
	}
	return canaries, nil
}

// GetCanaryTargetHealth judges the canary's target version on the runs started
// since the canary began that ended since its last change, so each traffic step
// is judged on new evidence and a slow failure still counts. A canceled run says
// nothing about the version.
func (q *Queries) GetCanaryTargetHealth(ctx context.Context, scope ProjectScope, canary domain.CanaryDeployment) (domain.CanaryTargetHealth, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCanaryTargetHealth")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.CanaryTargetHealth{}, fmt.Errorf("get canary target health: %w", err)
	}
	var runs, failed int
	var p99Secs float64
	err = q.db.QueryRow(ctx, `
		SELECT COUNT(*),
		       COUNT(*) FILTER (WHERE index_state <> 'pipeline_completed'),
		       COALESCE(percentile_cont(0.99) WITHIN GROUP (
		           ORDER BY EXTRACT(EPOCH FROM finished_at - COALESCE(started_at, created_at))), 0)::float8
		FROM runs
		WHERE kind = 'pipeline' AND definition_id = $1 AND project_id = $2 AND job_version = $3
		  AND created_at >= $4 AND finished_at >= $5
		  AND index_state IN ('pipeline_completed', 'pipeline_failed', 'pipeline_timed_out')
		  AND `+liveProject("$2"),
		canary.PipelineID, projectID, canary.TargetVersion, canary.CreatedAt, canary.UpdatedAt,
	).Scan(&runs, &failed, &p99Secs)
	if err != nil {
		return domain.CanaryTargetHealth{}, fmt.Errorf("get canary target health: %w", err)
	}
	health := domain.CanaryTargetHealth{Runs: runs, LatencyP99: time.Duration(p99Secs * float64(time.Second))}
	if runs > 0 {
		health.FailureRatePct = float64(failed) * 100 / float64(runs)
	}
	return health, nil
}

// MoveCanaryDeployment writes a traffic share and status over the canary as the
// caller read it, and appends entry to the Record in the same transaction. It
// reports false, and writes neither, when the canary has changed since.
func (q *Queries) MoveCanaryDeployment(ctx context.Context, scope ProjectScope, seen domain.CanaryDeployment, trafficPct int, status string, entry domain.AuditEvent) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MoveCanaryDeployment")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("move canary deployment: %w", err)
	}
	if err := scope.Stamp(&entry.ProjectID); err != nil {
		return false, fmt.Errorf("move canary deployment: %w", err)
	}
	var moved bool
	err = q.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		tag, err := tx.db.Exec(ctx, `
			UPDATE canary_deployments
			SET traffic_pct = $1, status = $2, updated_at = NOW(),
			    completed_at = CASE WHEN $2 = 'active' THEN NULL ELSE NOW() END
			WHERE id = $3 AND project_id = $4 AND status = 'active'
			  AND traffic_pct = $5 AND updated_at = $6
			  AND `+liveProject("$4"),
			trafficPct, status, seen.ID, projectID, seen.TrafficPct, seen.UpdatedAt)
		if err != nil {
			return err
		}
		moved = tag.RowsAffected() == 1
		if !moved {
			return nil
		}
		// A copy: the append fills what it is given, and a retry starts again.
		appended := entry
		return tx.AppendAuditEvents(ctx, &appended)
	})
	if err != nil {
		return false, fmt.Errorf("move canary deployment: %w", err)
	}
	return moved, nil
}
