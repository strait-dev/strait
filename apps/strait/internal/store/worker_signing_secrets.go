package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
)

// workerSigningSecretPurpose keeps the key of these secrets apart from every other use of the application key. The
// project and the environment follow it, so a value copied to another scope does not open there.
const workerSigningSecretPurpose = "strait:v1:worker-signing-secret:"

// ErrWorkerSigningSecretNotFound means that the scope has no worker signing secret.
var ErrWorkerSigningSecretNotFound = errors.New("the scope has no worker signing secret")

// ErrWorkerSigningSecretUnreadable means that the scope has a secret and no key of this process decrypts it. Another
// try does not help, unlike after an error of the database.
var ErrWorkerSigningSecretUnreadable = errors.New("the worker signing secret cannot be decrypted")

// WorkerSigningSecretDates is what may be shown of a worker signing secret.
type WorkerSigningSecretDates struct {
	CreatedAt time.Time
	// RotatedAt is nil until the secret was rotated once.
	RotatedAt *time.Time
	// PreviousExpiresAt is the end of the time in which the secret before this one signs too, or nil when none does.
	PreviousExpiresAt *time.Time
}

// WorkerSigningSecrets are the secrets that sign a workflow call to a worker. Both are empty for a scope that has
// none, and Previous is empty outside of the time both sign after a rotation.
type WorkerSigningSecrets struct {
	Current, Previous crypto.Secret
}

// The secret of a scope is of exactly that scope: a ProjectScope names the one of the workers whose key has no
// environment, and never that of an environment.

func workerSigningPurpose(projectID, environmentID string) string {
	return workerSigningSecretPurpose + projectID + ":" + environmentID
}

// RotateWorkerSigningSecret gives the scope a new secret and returns it in the clear, which nothing does again. The
// first call makes the secret. A later one keeps the secret it replaces for grace, in which calls are signed with
// both; one that was still kept from the rotation before ends at once. No grace ends the old secret now.
func (q *Queries) RotateWorkerSigningSecret(ctx context.Context, scope TenantScope, grace time.Duration) (crypto.Secret, WorkerSigningSecretDates, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RotateWorkerSigningSecret")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return crypto.Secret{}, WorkerSigningSecretDates{}, fmt.Errorf("rotate worker signing secret: %w", err)
	}
	random := make([]byte, crypto.DataKeySize)
	if _, err := rand.Read(random); err != nil {
		return crypto.Secret{}, WorkerSigningSecretDates{}, fmt.Errorf("rotate worker signing secret: %w", err)
	}
	secret := crypto.NewSecretString("whsec_" + hex.EncodeToString(random))
	stored, err := encryptFor(q.secretEncryptionKey, workerSigningPurpose(projectID, environmentID), secret)
	if err != nil {
		return crypto.Secret{}, WorkerSigningSecretDates{}, fmt.Errorf("rotate worker signing secret: %w", err)
	}
	var dates WorkerSigningSecretDates
	err = q.db.QueryRow(ctx, `
		INSERT INTO worker_signing_secrets AS s (project_id, environment_id, secret)
		SELECT $1::uuid, NULLIF($2, '')::uuid, $3
		WHERE `+liveProject("$1::uuid")+`
		  AND ($2 = '' OR EXISTS (SELECT 1 FROM environments e WHERE e.project_id = $1::uuid AND e.id = NULLIF($2, '')::uuid))
		ON CONFLICT (project_id, environment_id) DO UPDATE SET
			previous_secret = CASE WHEN $4::float8 > 0 THEN s.secret END,
			previous_expires_at = CASE WHEN $4::float8 > 0 THEN now() + make_interval(secs => $4::float8) END,
			secret = EXCLUDED.secret,
			rotated_at = now()
		RETURNING created_at, rotated_at, previous_expires_at`,
		projectID, environmentID, stored, grace.Seconds()).Scan(&dates.CreatedAt, &dates.RotatedAt, &dates.PreviousExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return crypto.Secret{}, WorkerSigningSecretDates{}, ErrProjectNotFound
	}
	if err != nil {
		return crypto.Secret{}, WorkerSigningSecretDates{}, fmt.Errorf("rotate worker signing secret: %w", err)
	}
	return secret, dates, nil
}

// GetWorkerSigningSecretDates returns when the secret of the scope was made and rotated, never the secret.
func (q *Queries) GetWorkerSigningSecretDates(ctx context.Context, scope TenantScope) (WorkerSigningSecretDates, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkerSigningSecretDates")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return WorkerSigningSecretDates{}, fmt.Errorf("get worker signing secret dates: %w", err)
	}
	var dates WorkerSigningSecretDates
	err = q.db.QueryRow(ctx, `
		SELECT created_at, rotated_at, CASE WHEN previous_expires_at > now() THEN previous_expires_at END
		FROM worker_signing_secrets WHERE project_id = $1 AND environment_id IS NOT DISTINCT FROM NULLIF($2, '')::uuid`,
		projectID, environmentID).Scan(&dates.CreatedAt, &dates.RotatedAt, &dates.PreviousExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkerSigningSecretDates{}, ErrWorkerSigningSecretNotFound
	}
	if err != nil {
		return WorkerSigningSecretDates{}, fmt.Errorf("get worker signing secret dates: %w", err)
	}
	return dates, nil
}

// DeleteWorkerSigningSecret removes the secret of the scope, and the one before it. Its workers get unsigned calls
// from then on.
func (q *Queries) DeleteWorkerSigningSecret(ctx context.Context, scope TenantScope) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteWorkerSigningSecret")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete worker signing secret: %w", err)
	}
	tag, err := q.db.Exec(ctx, `DELETE FROM worker_signing_secrets
		WHERE project_id = $1 AND environment_id IS NOT DISTINCT FROM NULLIF($2, '')::uuid`, projectID, environmentID)
	if err != nil {
		return fmt.Errorf("delete worker signing secret: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrWorkerSigningSecretNotFound
	}
	return nil
}

// OpenWorkerSigningSecrets returns the secrets that sign a workflow call to a worker of the scope now. A secret that
// cannot be read or decrypted is an error, so that nobody takes it for none and sends without a signature.
func (q *Queries) OpenWorkerSigningSecrets(ctx context.Context, scope TenantScope) (WorkerSigningSecrets, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenWorkerSigningSecrets")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return WorkerSigningSecrets{}, fmt.Errorf("open worker signing secrets: %w", err)
	}
	var current, previous string
	// The statement names its project, whatever scope the caller has: without one, row level security shows no row,
	// and that reads as a scope with no secret.
	err = q.boundTo(projectID).db.QueryRow(ctx, `
		SELECT secret, CASE WHEN previous_expires_at > now() THEN previous_secret ELSE '' END
		FROM worker_signing_secrets WHERE project_id = $1 AND environment_id IS NOT DISTINCT FROM NULLIF($2, '')::uuid`,
		projectID, environmentID).Scan(&current, &previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkerSigningSecrets{}, nil
	}
	if err != nil {
		return WorkerSigningSecrets{}, fmt.Errorf("open worker signing secrets: %w", err)
	}
	purpose := workerSigningPurpose(projectID, environmentID)
	var secrets WorkerSigningSecrets
	if secrets.Current, err = decryptFor(q.secretEncryptionKeyCandidates(), purpose, current); err != nil {
		return WorkerSigningSecrets{}, fmt.Errorf("open worker signing secrets: %w: %w", ErrWorkerSigningSecretUnreadable, err)
	}
	if previous != "" {
		if secrets.Previous, err = decryptFor(q.secretEncryptionKeyCandidates(), purpose, previous); err != nil {
			return WorkerSigningSecrets{}, fmt.Errorf("open worker signing secrets: %w: %w", ErrWorkerSigningSecretUnreadable, err)
		}
	}
	return secrets, nil
}
