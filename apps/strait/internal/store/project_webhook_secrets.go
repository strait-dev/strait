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

// projectWebhookSecretPurpose keeps the key of these secrets apart from every other use of the application key. The id
// of the project follows it.
const projectWebhookSecretPurpose = "strait:v1:project-webhook-secret:" //nolint:gosec // A key derivation label, not a credential.

// ErrProjectWebhookSecretNotFound means that the project has made no webhook secret yet.
var ErrProjectWebhookSecretNotFound = errors.New("the project has no webhook secret")

// ProjectWebhookSecretDates is what may be shown of the webhook secret of a project.
type ProjectWebhookSecretDates struct {
	CreatedAt time.Time
	// RotatedAt is nil until the secret was rotated once.
	RotatedAt *time.Time
	// PreviousExpiresAt is the end of the time in which the secret before this one signs too, or nil when none does.
	PreviousExpiresAt *time.Time
}

// RotateProjectWebhookSecret gives the project a new webhook secret and returns it in the clear, which nothing does
// again. The first call makes the secret. A later one keeps the secret it replaces for grace, in which deliveries are
// signed with both; one that was still kept from the rotation before ends at once. No grace ends the old secret now.
func (q *Queries) RotateProjectWebhookSecret(ctx context.Context, scope ProjectScope, grace time.Duration) (crypto.Secret, ProjectWebhookSecretDates, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RotateProjectWebhookSecret")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return crypto.Secret{}, ProjectWebhookSecretDates{}, fmt.Errorf("rotate project webhook secret: %w", err)
	}
	random := make([]byte, crypto.DataKeySize)
	if _, err := rand.Read(random); err != nil {
		return crypto.Secret{}, ProjectWebhookSecretDates{}, fmt.Errorf("rotate project webhook secret: %w", err)
	}
	secret := crypto.NewSecretString("whsec_" + hex.EncodeToString(random))
	stored, err := encryptFor(q.secretEncryptionKey, projectWebhookSecretPurpose+projectID, secret)
	if err != nil {
		return crypto.Secret{}, ProjectWebhookSecretDates{}, fmt.Errorf("rotate project webhook secret: %w", err)
	}
	var dates ProjectWebhookSecretDates
	err = q.db.QueryRow(ctx, `
		INSERT INTO project_webhook_secrets AS s (project_id, secret)
		SELECT $1::uuid, $2 WHERE `+liveProject("$1::uuid")+`
		ON CONFLICT (project_id) DO UPDATE SET
			previous_secret = CASE WHEN $3::float8 > 0 THEN s.secret END,
			previous_expires_at = CASE WHEN $3::float8 > 0 THEN now() + make_interval(secs => $3::float8) END,
			secret = EXCLUDED.secret,
			rotated_at = now()
		RETURNING created_at, rotated_at, previous_expires_at`,
		projectID, stored, grace.Seconds()).Scan(&dates.CreatedAt, &dates.RotatedAt, &dates.PreviousExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return crypto.Secret{}, ProjectWebhookSecretDates{}, ErrProjectNotFound
	}
	if err != nil {
		return crypto.Secret{}, ProjectWebhookSecretDates{}, fmt.Errorf("rotate project webhook secret: %w", err)
	}
	return secret, dates, nil
}

// GetProjectWebhookSecretDates returns when the webhook secret of the project was made and rotated, never the secret.
// It is ErrProjectWebhookSecretNotFound before the first RotateProjectWebhookSecret.
func (q *Queries) GetProjectWebhookSecretDates(ctx context.Context, scope ProjectScope) (ProjectWebhookSecretDates, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectWebhookSecretDates")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return ProjectWebhookSecretDates{}, fmt.Errorf("get project webhook secret dates: %w", err)
	}
	var dates ProjectWebhookSecretDates
	err = q.db.QueryRow(ctx, `
		SELECT created_at, rotated_at, CASE WHEN previous_expires_at > now() THEN previous_expires_at END
		FROM project_webhook_secrets WHERE project_id = $1`, projectID).
		Scan(&dates.CreatedAt, &dates.RotatedAt, &dates.PreviousExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ProjectWebhookSecretDates{}, ErrProjectWebhookSecretNotFound
	}
	if err != nil {
		return ProjectWebhookSecretDates{}, fmt.Errorf("get project webhook secret dates: %w", err)
	}
	return dates, nil
}

// OpenProjectWebhookSecrets returns the webhook secret of the project in the clear, and the one before it with the end
// of its grace period while that lasts. current is empty for a project that has made no secret. A secret that cannot be
// read or decrypted is an error, so that nobody takes it for none and sends without a signature.
func (q *Queries) OpenProjectWebhookSecrets(ctx context.Context, scope ProjectScope) (current, previous string, previousExpiresAt *time.Time, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenProjectWebhookSecrets")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", "", nil, fmt.Errorf("open project webhook secrets: %w", err)
	}
	var stored string
	var before *string
	err = q.db.QueryRow(ctx, `
		SELECT secret, CASE WHEN previous_expires_at > now() THEN previous_secret END,
		       CASE WHEN previous_expires_at > now() THEN previous_expires_at END
		FROM project_webhook_secrets WHERE project_id = $1`, projectID).Scan(&stored, &before, &previousExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil, nil
	}
	if err != nil {
		return "", "", nil, fmt.Errorf("open project webhook secrets: %w", err)
	}
	open := func(stored string) (string, error) {
		secret, err := decryptFor(q.secretEncryptionKeyCandidates(), projectWebhookSecretPurpose+projectID, stored)
		if err != nil {
			return "", fmt.Errorf("open project webhook secrets: %w", err)
		}
		return string(secret.Reveal()), nil
	}
	if current, err = open(stored); err != nil {
		return "", "", nil, err
	}
	if before != nil {
		if previous, err = open(*before); err != nil {
			return "", "", nil, err
		}
	}
	return current, previous, previousExpiresAt, nil
}
