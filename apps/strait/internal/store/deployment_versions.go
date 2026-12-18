package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// deploymentVersionColumns is the shared column list used by all deployment version queries.
const deploymentVersionColumns = `id, project_id, environment, runtime, artifact_uri, manifest, checksum, status,
			strategy, canary_percent, EXTRACT(EPOCH FROM canary_duration) * 1000000,
			finalized_at, promoted_at, rollback_from_deployment_id, created_by, updated_by, created_at, updated_at,
			manifest_format, manifest_checksum, replaced_deployment_id`

// DeploymentLabelTakenError refuses the promote of a bundle while another environment label of the project has an
// active one: each bundle covers the whole project, so the two would write over each other.
type DeploymentLabelTakenError struct{ Environment string }

func (e *DeploymentLabelTakenError) Error() string {
	return fmt.Sprintf("environment %q already has an active deployment with a bundle", e.Environment)
}

// checksumOfManifest is the SHA-256 of a manifest written without spaces and with its keys in order, so that it does
// not depend on how the caller or the database writes the document.
func checksumOfManifest(manifest json.RawMessage) (string, error) {
	decoder := json.NewDecoder(bytes.NewReader(manifest))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return "", fmt.Errorf("read manifest: %w", err)
	}
	var canonical bytes.Buffer
	encoder := json.NewEncoder(&canonical)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(document); err != nil {
		return "", fmt.Errorf("write manifest: %w", err)
	}
	sum := sha256.Sum256(bytes.TrimSuffix(canonical.Bytes(), []byte("\n")))
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func scanDeploymentVersion(scanner dbscan.Scanner) (*domain.DeploymentVersion, error) {
	var deployment domain.DeploymentVersion
	var manifest []byte
	var checksum *string
	var strategy string
	var canaryDurationUs *float64
	var rollbackFromDeploymentID, replacedDeploymentID *string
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
		&deployment.ManifestFormat,
		&deployment.ManifestChecksum,
		&replacedDeploymentID,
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
	// A deployment from before the server made the checksum has none stored.
	if deployment.ManifestChecksum == "" && len(manifest) > 0 {
		if deployment.ManifestChecksum, err = checksumOfManifest(manifest); err != nil {
			return nil, err
		}
	}
	deployment.ReplacedDeployment = lo.FromPtr(replacedDeploymentID)
	deployment.Checksum = lo.FromPtr(checksum)
	deployment.RollbackFromDeployment = lo.FromPtr(rollbackFromDeploymentID)
	deployment.CreatedBy = lo.FromPtr(createdBy)
	deployment.UpdatedBy = lo.FromPtr(updatedBy)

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
	if deployment.ManifestFormat == "" {
		deployment.ManifestFormat = domain.DeploymentManifestJSON
	}
	if len(deployment.Manifest) == 0 {
		deployment.Manifest = json.RawMessage(`{}`)
	}
	var err error
	if deployment.ManifestChecksum, err = checksumOfManifest(deployment.Manifest); err != nil {
		return fmt.Errorf("create deployment version: %w", err)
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
			environment_id,
			manifest_format,
			manifest_checksum
		)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, make_interval(secs => $11), $12, $13,
			NULLIF($14::text, '')::uuid, $15, $16)
		RETURNING created_at, updated_at`

	var canaryDurationSecs *float64
	if deployment.CanaryDuration != nil {
		secs := deployment.CanaryDuration.Seconds()
		canaryDurationSecs = &secs
	}

	err = q.db.QueryRow(
		ctx,
		query,
		deployment.ID,
		deployment.ProjectID,
		deployment.Environment,
		deployment.Runtime,
		deployment.ArtifactURI,
		deployment.Manifest,
		deployment.Checksum,
		string(deployment.Status),
		string(deployment.Strategy),
		deployment.CanaryPercent,
		canaryDurationSecs,
		deployment.CreatedBy,
		deployment.UpdatedBy,
		callerEnvironment(ctx),
		string(deployment.ManifestFormat),
		deployment.ManifestChecksum,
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
// promoted deployment stays promoted. A checksum that is not the one of the
// manifest is refused and changes nothing; an empty one is not checked.
func (q *Queries) FinalizeDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, manifestChecksum, updatedBy string) (*domain.DeploymentVersion, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("finalize deployment version: %w", err)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinalizeDeploymentVersionScoped")
	defer span.End()

	if manifestChecksum != "" {
		// No statement changes a manifest, so this stays true until the update.
		draft, err := q.GetDeploymentVersionScoped(ctx, scope, deploymentID)
		if err != nil {
			return nil, fmt.Errorf("finalize deployment version: %w", err)
		}
		if draft.ManifestChecksum != manifestChecksum {
			return nil, ErrDeploymentManifestMismatch
		}
	}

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
// the whole project. The deployment keeps the name of the one it replaced.
//
// It only moves the deployment. The caller applies the bundle of one that has
// one, in the same transaction, which then holds the lock on the project's
// configuration alone (specs/bundle-apply).
func (q *Queries) PromoteDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PromoteDeploymentVersionScoped")
	defer span.End()

	return q.promoteDeploymentVersion(ctx, scope, deploymentID, environment, updatedBy, false)
}

// RollbackDeploymentVersionScoped is PromoteDeploymentVersionScoped for an
// earlier deployment, and records the one it rolled back from. The name of the
// deployment that the target itself had replaced stays, so that the next rollback
// goes one further back.
func (q *Queries) RollbackDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RollbackDeploymentVersionScoped")
	defer span.End()

	return q.promoteDeploymentVersion(ctx, scope, deploymentID, environment, updatedBy, true)
}

//nolint:cyclop,gocognit,gocyclo,maintidx // One transaction that retires the active version and promotes the new one.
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
		taken, err := txQ.getOtherBundleLabel(ctx, projectID, environmentID, deploymentID, environment)
		if err != nil {
			return err
		}
		if taken != "" {
			return &DeploymentLabelTakenError{Environment: taken}
		}
		// A project-wide promote can replace one for each environment. It names the one of its own, if there is one.
		var previousPromotedID *string
		previousArgs := sqlArgs{projectID, environment, deploymentID}
		row := txQ.db.QueryRow(
			ctx,
			`SELECT id FROM deployment_versions WHERE project_id = $1 AND environment = $2 AND promoted_at IS NOT NULL`+
				inEnvironment(&previousArgs, "environment_id", environmentID)+
				` ORDER BY (environment_id IS NOT DISTINCT FROM (
					SELECT t.environment_id FROM deployment_versions t WHERE t.id = $3 AND t.project_id = $1)) DESC,
					promoted_at DESC LIMIT 1 FOR UPDATE`,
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
				END,
				replaced_deployment_id = CASE
					WHEN NOT $5::boolean AND NULLIF($6::text, '')::uuid <> id THEN NULLIF($6::text, '')::uuid
					ELSE replaced_deployment_id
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

// getOtherBundleLabel returns the other environment label that has an active bundle, when the deployment has a bundle
// too. It is empty when there is none. The transaction holds the lock on the project's configuration, so no other
// promote can come in between.
func (q *Queries) getOtherBundleLabel(ctx context.Context, projectID, environmentID, deploymentID, environment string) (string, error) {
	args := sqlArgs{deploymentID, projectID, environment}
	var taken string
	err := q.db.QueryRow(ctx, `
		SELECT active.environment
		FROM deployment_versions t
		JOIN deployment_versions active ON active.project_id = t.project_id AND active.environment <> t.environment
			AND active.promoted_at IS NOT NULL AND active.manifest_format = 'bundle'
		WHERE t.id = $1 AND t.project_id = $2 AND t.environment = $3
			AND t.manifest_format = 'bundle' AND t.status IN ('finalized', 'promoted')`+
		inEnvironment(&args, "t.environment_id", environmentID)+`
		ORDER BY active.promoted_at
		LIMIT 1`, args...).Scan(&taken)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find the active bundle of another environment: %w", err)
	}
	return taken, nil
}

// DeploymentRetention is how long a deployment that is not in use is kept after it last changed: when it was
// created, finalized, or replaced by another.
const DeploymentRetention = 90 * 24 * time.Hour

// retainedDeployment is true for a row d of deployment_versions that may be deleted: it is past its retention, which
// the parameter gives in seconds, it is not active, and no active deployment of the project replaced it or was rolled
// back to from it.
func retainedDeployment(seconds string) string {
	return `d.updated_at < now() - make_interval(secs => ` + seconds + `) AND d.promoted_at IS NULL
	AND NOT EXISTS (
		SELECT 1 FROM deployment_versions active
		WHERE active.project_id = d.project_id AND active.promoted_at IS NOT NULL
		  AND d.id IN (active.replaced_deployment_id, active.rollback_from_deployment_id))`
}

// ListDeploymentRetentionProjects returns the live projects that have a deployment past its retention.
func (q *Queries) ListDeploymentRetentionProjects(ctx context.Context, system SystemScope) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListDeploymentRetentionProjects")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list deployment retention projects: %w", err)
	}
	var projects []string
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		rows, err := tq.db.Query(ctx, `
			SELECT DISTINCT d.project_id::text FROM deployment_versions d
			WHERE `+liveProject("d.project_id")+` AND `+retainedDeployment("$1"), DeploymentRetention.Seconds())
		if err != nil {
			return err
		}
		projects, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list deployment retention projects: %w", err)
	}
	return projects, nil
}

// DeleteRetainedDeployments deletes up to limit deployments of one project that are past their retention. It keeps
// the active deployment of each label, and the ones that deployment can be rolled back to or was rolled back from.
//
// It shares the lock on the project's configuration, so no promote runs beside it. Without that, a promote could make
// a deployment the one a rollback goes to after the delete chose it (specs/bundle-apply, BundleApplyBrokenSweep.cfg).
func (q *Queries) DeleteRetainedDeployments(ctx context.Context, scope ProjectScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteRetainedDeployments")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("delete retained deployments: %w", err)
	}
	var deleted int64
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, tq *Queries) error {
		tag, err := tq.db.Exec(ctx, `
			DELETE FROM deployment_versions WHERE project_id = $1 AND promoted_at IS NULL AND id IN (
				SELECT d.id FROM deployment_versions d
				WHERE d.project_id = $1 AND `+liveProject("$1")+` AND `+retainedDeployment("$2")+`
				ORDER BY d.updated_at, d.id
				LIMIT $3)`, projectID, DeploymentRetention.Seconds(), limit)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("delete retained deployments: %w", err)
	}
	return deleted, nil
}
