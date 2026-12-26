package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// The secrets table holds one sealed value per name and scope. Scope kind
// "environment" is an environment variable; scope kind "job" is a value one
// job's dispatch carries. A domain.JobSecret with no JobID is an environment
// variable.

const (
	secretScopeEnvironment = "environment"
	secretScopeJob         = "job"

	// defaultSecretEnvironmentSlug is the environment a job that names none
	// reads its secrets from.
	defaultSecretEnvironmentSlug = "production"
)

// secretColumns never include value_sealed: only a read that opens secrets
// asks for the envelope.
//
//nolint:gosec // G101: a column list, no credential.
const secretColumns = `id::text, project_id::text, COALESCE(job_id::text, ''), COALESCE(environment_id::text, ''),
	name, key_version, created_at, updated_at`

// secretInScope filters on the scope's project ($1) and, for an
// environment-bound scope, its environment ($2).
func secretInScope() string {
	return `project_id = $1
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND scope_kind IN ('` + secretScopeEnvironment + `', '` + secretScopeJob + `')
		  AND ` + liveProject("$1")
}

func scanSecret(scanner scanTarget) (*domain.JobSecret, error) {
	var secret domain.JobSecret
	err := scanner.Scan(
		&secret.ID, &secret.ProjectID, &secret.JobID, &secret.Environment,
		&secret.SecretKey, &secret.KeyVersion, &secret.CreatedAt, &secret.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &secret, nil
}

// secretEnvironmentID turns an environment id or slug into the id of one of the
// project's environments. "" and the default slug of a project that has no
// environment mean the whole project, returned as "".
func (q *Queries) secretEnvironmentID(ctx context.Context, projectID, environment string) (string, error) {
	if environment == "" {
		return "", nil
	}
	column := "slug"
	if _, err := uuid.Parse(environment); err == nil {
		column = "id::text"
	}
	var id string
	err := q.db.QueryRow(ctx,
		`SELECT id::text FROM environments WHERE project_id = $1 AND `+column+` = $2`,
		projectID, environment,
	).Scan(&id)
	switch {
	case err == nil:
		return id, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return "", fmt.Errorf("resolve secret environment: %w", err)
	case environment == defaultSecretEnvironmentSlug:
		return "", nil
	default:
		return "", ErrEnvironmentNotFound
	}
}

// CreateJobSecret seals secret.Value and stores it. On return Value is cleared
// and Environment holds the environment id.
//
//nolint:cyclop,gocyclo,maintidx // Seal and insert one secret, with the checks of its owner.
func (q *Queries) CreateJobSecret(ctx context.Context, scope TenantScope, secret *domain.JobSecret) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobSecret")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create secret: %w", err)
	}
	if err := checkStamp(keyProjectID, secret.ProjectID, projectID); err != nil {
		return fmt.Errorf("create secret: %w", err)
	}
	secret.ProjectID = projectID
	if err := q.requireWritableProject(ctx, projectID); err != nil {
		return fmt.Errorf("create secret: %w", err)
	}
	target, err := q.secretEnvironmentID(ctx, projectID, secret.Environment)
	if err != nil {
		return fmt.Errorf("create secret: %w", err)
	}
	if environmentID != "" && target != environmentID {
		return fmt.Errorf("create secret: %w", ErrScopeMismatch)
	}

	kind := secretScopeEnvironment
	if secret.JobID != "" {
		kind = secretScopeJob
		if err := q.checkSecretJob(ctx, projectID, secret.JobID, target); err != nil {
			return err
		}
	}
	envelope, keyVersion, err := q.sealValue(ctx, projectID, target, crypto.NewSecret(secret.Value.Reveal()))
	if err != nil {
		return fmt.Errorf("create secret: %w", err)
	}
	if secret.ID == "" {
		secret.ID = domain.NewIDString()
	}

	// A secret of an environment is one of its variables, and a bundle names those.
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		return q.db.QueryRow(ctx, `
		INSERT INTO secrets (id, project_id, environment_id, scope_kind, scope_id, name, value_sealed, key_version)
		VALUES ($1, $2, NULLIF($3, '')::uuid, $4, NULLIF($5, '')::uuid, $6, $7, $8)
		RETURNING created_at, updated_at`,
			secret.ID, projectID, target, kind, secret.JobID, secret.SecretKey, envelope, keyVersion,
		).Scan(&secret.CreatedAt, &secret.UpdatedAt)
	})
	if err != nil {
		if violatesUnique(err, secretNameUniqueIndex) {
			return refusedAs(ErrJobSecretExists, err)
		}
		return fmt.Errorf("create secret: %w", err)
	}
	secret.Environment = target
	secret.KeyVersion = keyVersion
	secret.Value = domain.SecretValue{}
	return nil
}

// checkSecretJob refuses a secret for a job of another project, or in an
// environment other than the one the job runs in.
func (q *Queries) checkSecretJob(ctx context.Context, projectID, jobID, environmentID string) error {
	var jobEnvironmentID string
	err := q.db.QueryRow(ctx,
		`SELECT COALESCE(environment_id::text, '') FROM jobs WHERE id = $1 AND project_id = $2`,
		jobID, projectID,
	).Scan(&jobEnvironmentID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrJobNotFound
		}
		return fmt.Errorf("create secret verify job: %w", err)
	}
	if jobEnvironmentID != "" && jobEnvironmentID != environmentID {
		return errors.New("create secret: secret environment does not match job environment")
	}
	return nil
}

// GetJobSecret returns a secret's name and metadata, never its value.
func (q *Queries) GetJobSecret(ctx context.Context, scope TenantScope, id string) (*domain.JobSecret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobSecret")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get secret: %w", err)
	}
	secret, err := scanSecret(q.db.QueryRow(ctx,
		`SELECT `+secretColumns+` FROM secrets WHERE id = $3 AND `+secretInScope(),
		projectID, environmentID, id,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobSecretNotFound
		}
		return nil, fmt.Errorf("get secret: %w", err)
	}
	return secret, nil
}

// ListJobSecrets lists names and metadata, never values. environment is an id
// or a slug.
func (q *Queries) ListJobSecrets(ctx context.Context, scope TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobSecrets")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list secrets: %w", err)
	}
	query := `SELECT ` + secretColumns + ` FROM secrets WHERE ` + secretInScope()
	args := sqlArgs{projectID, environmentID}

	if jobID != "" {
		args = append(args, jobID)
		query += fmt.Sprintf(" AND job_id = $%d", len(args))
	}
	if environment != "" {
		target, resolveErr := q.secretEnvironmentID(ctx, projectID, environment)
		if resolveErr != nil {
			if errors.Is(resolveErr, ErrEnvironmentNotFound) {
				return []domain.JobSecret{}, nil
			}
			return nil, fmt.Errorf("list secrets: %w", resolveErr)
		}
		args = append(args, target)
		query += fmt.Sprintf(" AND environment_id IS NOT DISTINCT FROM NULLIF($%d, '')::uuid", len(args))
	}
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list secrets: %w", err)
	}
	defer rows.Close()

	secrets := make([]domain.JobSecret, 0, limit)
	for rows.Next() {
		secret, scanErr := scanSecret(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("list secrets scan: %w", scanErr)
		}
		secrets = append(secrets, *secret)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list secrets rows: %w", err)
	}
	return secrets, nil
}

// UpdateJobSecretValue seals a new value under the current key and drops the
// old one.
func (q *Queries) UpdateJobSecretValue(ctx context.Context, scope TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateJobSecretValue")
	defer span.End()

	current, err := q.GetJobSecret(ctx, scope, id)
	if err != nil {
		return nil, err
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("update secret: %w", err)
	}
	envelope, keyVersion, err := q.sealValue(ctx, projectID, current.Environment, value)
	if err != nil {
		return nil, fmt.Errorf("update secret: %w", err)
	}
	secret, err := scanSecret(q.db.QueryRow(ctx, `
		UPDATE secrets
		SET value_sealed = $4, key_version = $5, rotated_at = NOW(), updated_at = NOW()
		WHERE id = $3 AND `+secretInScope()+`
		RETURNING `+secretColumns,
		projectID, environmentID, id, envelope, keyVersion,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrJobSecretNotFound
		}
		return nil, fmt.Errorf("update secret: %w", err)
	}
	return secret, nil
}

// DeleteJobSecret removes a secret.
func (q *Queries) DeleteJobSecret(ctx context.Context, scope TenantScope, id string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteJobSecret")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete secret: %w", err)
	}
	var tag pgconn.CommandTag
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		var err error
		tag, err = q.db.Exec(ctx,
			`DELETE FROM secrets WHERE id = $3 AND `+secretInScope(),
			projectID, environmentID, id,
		)
		return err
	})
	if err != nil {
		return fmt.Errorf("delete secret: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobSecretNotFound
	}
	return nil
}

//nolint:gosec // SQL text, not a credential.
const listJobSecretsByJobSQL = `
	SELECT s.id::text, COALESCE(s.environment_id::text, ''), s.name, s.value_sealed, s.key_version, s.created_at, s.updated_at
	FROM jobs j
	JOIN secrets s ON s.project_id = j.project_id AND s.job_id = j.id
	WHERE j.id = $1
	  AND j.project_id = $2
	  AND s.environment_id IS NOT DISTINCT FROM COALESCE(
	    j.environment_id,
	    NULLIF($3, '')::uuid,
	    (SELECT e.id FROM environments e WHERE e.project_id = j.project_id AND e.slug = $4)
	  )
	ORDER BY s.name ASC, s.created_at ASC`

func scanJobSecretsByJob(rows pgx.Rows, projectID, jobID string) ([]domain.JobSecret, []string, []domain.SealedValue, error) {
	defer rows.Close()

	var secrets []domain.JobSecret
	var environmentIDs []string
	var envelopes []domain.SealedValue
	for rows.Next() {
		secret := domain.JobSecret{ProjectID: projectID, JobID: jobID}
		var envelope []byte
		if err := rows.Scan(&secret.ID, &secret.Environment, &secret.SecretKey, &envelope, &secret.KeyVersion, &secret.CreatedAt, &secret.UpdatedAt); err != nil {
			return nil, nil, nil, fmt.Errorf("list secrets by job scan: %w", err)
		}
		secrets = append(secrets, secret)
		environmentIDs = append(environmentIDs, secret.Environment)
		envelopes = append(envelopes, domain.NewSealedValue(envelope))
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, fmt.Errorf("list secrets by job rows: %w", err)
	}
	return secrets, environmentIDs, envelopes, nil
}

// ListJobSecretsByJob opens the secrets one job's dispatch carries: those of
// the job's environment, else of environment, else of the production one. A
// value that cannot be opened fails the whole call, and so does a deleted
// project, so a run never starts with some of its secrets missing.
func (q *Queries) ListJobSecretsByJob(ctx context.Context, scope ProjectScope, jobID, environment string) ([]domain.JobSecret, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobSecretsByJob")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list secrets by job: %w", err)
	}
	if err := q.requireWritableProject(ctx, projectID); err != nil {
		return nil, fmt.Errorf("list secrets by job: %w", err)
	}

	rows, err := q.db.Query(ctx, listJobSecretsByJobSQL, jobID, projectID, environment, defaultSecretEnvironmentSlug)
	if err != nil {
		return nil, fmt.Errorf("list secrets by job: %w", err)
	}
	secrets, environmentIDs, envelopes, err := scanJobSecretsByJob(rows, projectID, jobID)
	if err != nil {
		return nil, err
	}

	values, failed, err := q.openEnvironmentValues(ctx, projectID, environmentIDs, envelopes)
	if err != nil {
		if failed >= 0 {
			return nil, fmt.Errorf("list secrets by job: secret %s: %w", secrets[failed].SecretKey, err) //nolint:nilaway // failed holds indexes into secrets
		}
		return nil, fmt.Errorf("list secrets by job: %w", err)
	}
	for i := range secrets {
		secrets[i].Value = domain.NewSecretValue(values[i].Reveal())
		values[i].Destroy()
	}
	return secrets, nil
}
