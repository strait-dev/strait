package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// deploymentVersionColumns is the shared column list used by all deployment version queries.
const deploymentVersionColumns = `id, project_id, environment, runtime, artifact_uri, manifest, checksum, status,
			strategy, canary_percent, EXTRACT(EPOCH FROM canary_duration) * 1000000,
			finalized_at, promoted_at, rollback_from_deployment_id, created_by, updated_by, created_at, updated_at`

func scanDeploymentVersion(scanner dbscan.Scanner) (*domain.DeploymentVersion, error) {
	var deployment domain.DeploymentVersion
	var manifest []byte
	var checksum *string
	var strategy string
	var canaryDurationUs *float64
	var rollbackFromDeploymentID *string
	var createdBy *string
	var updatedBy *string

	err := scanner.Scan(
		&deployment.ID,
		&deployment.ProjectID,
		&deployment.Environment,
		&deployment.Runtime,
		&deployment.ArtifactURI,
		&manifest,
		&checksum,
		&deployment.Status,
		&strategy,
		&deployment.CanaryPercent,
		&canaryDurationUs,
		&deployment.FinalizedAt,
		&deployment.PromotedAt,
		&rollbackFromDeploymentID,
		&createdBy,
		&updatedBy,
		&deployment.CreatedAt,
		&deployment.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	deployment.Strategy = domain.DeploymentStrategy(strategy)
	if canaryDurationUs != nil {
		d := time.Duration(*canaryDurationUs * float64(time.Microsecond))
		deployment.CanaryDuration = &d
	}
	if len(manifest) > 0 {
		deployment.Manifest = json.RawMessage(manifest)
	}
	if checksum != nil {
		deployment.Checksum = *checksum
	}
	if rollbackFromDeploymentID != nil {
		deployment.RollbackFromDeployment = *rollbackFromDeploymentID
	}
	if createdBy != nil {
		deployment.CreatedBy = *createdBy
	}
	if updatedBy != nil {
		deployment.UpdatedBy = *updatedBy
	}

	return &deployment, nil
}

//nolint:maintidx // One insert, its parameters and its error mapping.
func (q *Queries) CreateDeploymentVersion(ctx context.Context, deployment *domain.DeploymentVersion) error {
	q = q.forRecord(ctx, deployment.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateDeploymentVersion")
	defer span.End()

	if deployment.ID == "" {
		deployment.ID = domain.NewIDString()
	}
	if deployment.Status == "" {
		deployment.Status = domain.DeploymentVersionStatusDraft
	}
	if !deployment.Status.IsValid() {
		return fmt.Errorf("create deployment version: invalid status %q", deployment.Status)
	}
	if deployment.Strategy == "" {
		deployment.Strategy = domain.DeploymentStrategyDirect
	}

	query := `
		INSERT INTO deployment_versions (
			id,
			project_id,
			environment,
			runtime,
			artifact_uri,
			manifest,
			checksum,
			status,
			strategy,
			canary_percent,
			canary_duration,
			created_by,
			updated_by,
			environment_id
		)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, make_interval(secs => $11), $12, $13,
			NULLIF($14::text, '')::uuid)
		RETURNING created_at, updated_at`

	manifest := deployment.Manifest
	if len(manifest) == 0 {
		manifest = json.RawMessage(`{}`)
	}

	var canaryDurationSecs *float64
	if deployment.CanaryDuration != nil {
		secs := deployment.CanaryDuration.Seconds()
		canaryDurationSecs = &secs
	}

	err := q.db.QueryRow(
		ctx,
		query,
		deployment.ID,
		deployment.ProjectID,
		deployment.Environment,
		deployment.Runtime,
		deployment.ArtifactURI,
		manifest,
		deployment.Checksum,
		string(deployment.Status),
		string(deployment.Strategy),
		deployment.CanaryPercent,
		canaryDurationSecs,
		deployment.CreatedBy,
		deployment.UpdatedBy,
		callerEnvironment(ctx),
	).Scan(&deployment.CreatedAt, &deployment.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create deployment version: %w", err)
	}

	return nil
}

func (q *Queries) GetDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID string) (*domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetDeploymentVersionScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get deployment version: %w", err)
	}

	args := sqlArgs{deploymentID, projectID}
	query := `
		SELECT ` + deploymentVersionColumns + `
		FROM deployment_versions
		WHERE id = $1 AND project_id = $2 AND ` + liveProject("$2") + inEnvironment(&args, "environment_id", environmentID)

	deployment, err := scanDeploymentVersion(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrDeploymentVersionNotFound
		}
		return nil, fmt.Errorf("get deployment version: %w", err)
	}

	return deployment, nil
}

func (q *Queries) ListDeploymentVersionsScoped(ctx context.Context, scope TenantScope, environment string, limit int, cursor *domain.PageCursor) ([]domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeploymentVersionsScoped")
	defer span.End()

	projectID, environmentID, bindErr := bindScope(scope)
	if bindErr != nil {
		return nil, fmt.Errorf("list deployment versions: %w", bindErr)
	}

	if limit <= 0 {
		limit = 50
	}

	args := sqlArgs{projectID, environment}
	query := `
		SELECT ` + deploymentVersionColumns + `
		FROM deployment_versions
		WHERE project_id = $1 AND ` + liveProject("$1") + `
			AND ($2 = '' OR environment = $2)` +
		inEnvironment(&args, "environment_id", environmentID) +
		keysetAfter(&args, cursor, "created_at", "id", newestFirst) +
		keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list deployment versions: %w", err)
	}
	defer rows.Close()

	versions := make([]domain.DeploymentVersion, 0)
	for rows.Next() {
		version, scanErr := scanDeploymentVersion(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list deployment versions: %w", scanErr)
		}
		versions = append(versions, *version)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list deployment versions: %w", err)
	}

	return versions, nil
}

// FinalizeDeploymentVersionScoped finalizes a draft the scope can see. A
// promoted deployment stays promoted.
func (q *Queries) FinalizeDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, updatedBy string) (*domain.DeploymentVersion, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("finalize deployment version: %w", err)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinalizeDeploymentVersionScoped")
	defer span.End()

	args := sqlArgs{deploymentID, projectID, updatedBy}
	query := `
		UPDATE deployment_versions
		SET status = CASE WHEN status = 'promoted' THEN 'promoted' ELSE 'finalized' END,
			finalized_at = COALESCE(finalized_at, NOW()),
			updated_by = COALESCE(NULLIF($3, ''), updated_by),
			updated_at = NOW()
		WHERE id = $1 AND project_id = $2` + inEnvironment(&args, "environment_id", environmentID) + `
		RETURNING ` + deploymentVersionColumns

	deployment, err := scanDeploymentVersion(q.db.QueryRow(ctx, query, args...))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrDeploymentVersionNotFound
		}
		return nil, fmt.Errorf("finalize deployment version: %w", err)
	}

	return deployment, nil
}

// PromoteDeploymentVersionScoped promotes a finalized deployment the scope can
// see for its environment label. A project-wide scope demotes every deployment
// promoted for the label. An environment-bound scope demotes only its own
// environment's, so it never writes the promotion of another environment or of
// the whole project.
func (q *Queries) PromoteDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PromoteDeploymentVersionScoped")
	defer span.End()

	return q.promoteDeploymentVersion(ctx, scope, deploymentID, environment, updatedBy, false)
}

// RollbackDeploymentVersionScoped is PromoteDeploymentVersionScoped for an
// earlier deployment, and records the one it replaces.
func (q *Queries) RollbackDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RollbackDeploymentVersionScoped")
	defer span.End()

	return q.promoteDeploymentVersion(ctx, scope, deploymentID, environment, updatedBy, true)
}

//nolint:gocognit,maintidx // One transaction that retires the active version and promotes the new one.
func (q *Queries) promoteDeploymentVersion(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string, rollback bool) (*domain.DeploymentVersion, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("promote deployment version: %w", err)
	}
	if _, ok := q.db.(TxBeginner); !ok {
		return nil, errors.New("promote deployment version: transactional database required")
	}

	var promoted *domain.DeploymentVersion
	err = q.atomically(ctx, func(ctx context.Context, txQ *Queries) error {
		// Before any deployment row, and alone: a promote replaces what the project runs.
		if err := txQ.lockProjectConfig(ctx, projectID); err != nil {
			return err
		}
		var previousPromotedID *string
		previousArgs := sqlArgs{projectID, environment}
		row := txQ.db.QueryRow(
			ctx,
			`SELECT id FROM deployment_versions WHERE project_id = $1 AND environment = $2 AND promoted_at IS NOT NULL`+
				inEnvironment(&previousArgs, "environment_id", environmentID)+
				` ORDER BY promoted_at DESC LIMIT 1 FOR UPDATE`,
			previousArgs...,
		)
		if scanErr := row.Scan(&previousPromotedID); scanErr != nil && !errors.Is(scanErr, pgx.ErrNoRows) {
			return fmt.Errorf("load currently promoted deployment version: %w", scanErr)
		}

		demoteArgs := sqlArgs{projectID, environment, updatedBy}
		if _, execErr := txQ.db.Exec(
			ctx,
			`UPDATE deployment_versions
			 SET promoted_at = NULL,
				 status = CASE WHEN status = 'promoted' THEN 'finalized' ELSE status END,
				 updated_by = COALESCE(NULLIF($3, ''), updated_by),
				 updated_at = NOW()
			 WHERE project_id = $1 AND environment = $2 AND promoted_at IS NOT NULL`+
				inEnvironment(&demoteArgs, "environment_id", environmentID),
			demoteArgs...,
		); execErr != nil {
			return fmt.Errorf("clear promoted deployment versions: %w", execErr)
		}

		rollbackFromID := ""
		if previousPromotedID != nil {
			rollbackFromID = *previousPromotedID
		}

		promoteArgs := sqlArgs{deploymentID, projectID, environment, updatedBy, rollback, rollbackFromID}
		query := `
			UPDATE deployment_versions
			SET status = 'promoted',
				promoted_at = NOW(),
				updated_by = COALESCE(NULLIF($4, ''), updated_by),
				updated_at = NOW(),
				rollback_from_deployment_id = CASE
					WHEN $5::boolean AND NULLIF($6::text, '')::uuid IS DISTINCT FROM id THEN NULLIF($6::text, '')::uuid
					ELSE rollback_from_deployment_id
				END
			WHERE id = $1 AND project_id = $2 AND environment = $3
				AND status IN ('finalized', 'promoted')` + inEnvironment(&promoteArgs, "environment_id", environmentID) + `
			RETURNING ` + deploymentVersionColumns

		var promoteErr error
		promoted, promoteErr = scanDeploymentVersion(txQ.db.QueryRow(ctx, query, promoteArgs...))
		if errors.Is(promoteErr, pgx.ErrNoRows) {
			// Either no such deployment for this scope and label, which rolls the
			// demotion back, or a draft that has not been finalized yet.
			var status string
			statusArgs := sqlArgs{deploymentID, projectID, environment}
			statusErr := txQ.db.QueryRow(
				ctx,
				`SELECT status FROM deployment_versions WHERE id = $1 AND project_id = $2 AND environment = $3`+
					inEnvironment(&statusArgs, "environment_id", environmentID),
				statusArgs...,
			).Scan(&status)
			if statusErr == nil {
				return ErrDeploymentVersionNotFinalized
			}
			return ErrDeploymentVersionNotFound
		}
		if promoteErr != nil {
			return fmt.Errorf("promote deployment version: %w", promoteErr)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return promoted, nil
}
