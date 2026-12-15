package store

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/crypto"
)

// workflowSecretPurpose keeps the key of these secrets apart from every other use of the application key.
// The project is part of it, so a value copied to another project does not open there.
const workflowSecretPurpose = "strait:v1:workflow-endpoint-signing-secret:" //nolint:gosec // A key derivation label, not a credential.

func workflowSecretKey(applicationKey, projectID string) ([]byte, error) {
	if applicationKey == "" {
		return nil, errors.New("secret encryption key is not configured")
	}
	key, err := hkdf.Key(sha256.New, []byte(applicationKey), nil, workflowSecretPurpose+projectID, crypto.DataKeySize)
	if err != nil {
		return nil, fmt.Errorf("derive the workflow secret key: %w", err)
	}
	return key, nil
}

// encryptWorkflowSecret and decryptWorkflowSecret touch no row: the project only names the key.
func encryptWorkflowSecret(applicationKey, projectID string, secret crypto.Secret) (string, error) {
	key, err := workflowSecretKey(applicationKey, projectID)
	if err != nil {
		return "", err
	}
	plain := secret.Reveal()
	defer clear(plain)
	return encryptSecret(string(plain), key)
}

func decryptWorkflowSecret(applicationKeys []string, projectID, stored string) (crypto.Secret, error) {
	lastErr := errors.New("secret encryption key is not configured")
	for _, applicationKey := range applicationKeys {
		key, err := workflowSecretKey(applicationKey, projectID)
		if err != nil {
			return crypto.Secret{}, err
		}
		plain, err := decryptSecret(stored, key)
		if err == nil {
			return crypto.NewSecretString(plain), nil
		}
		lastErr = err
	}
	return crypto.Secret{}, fmt.Errorf("open a workflow signing secret: %w", lastErr)
}

// WorkflowSigningSecrets are the secrets that sign a call to one endpoint. Previous is empty outside of
// the time both sign after a rotation.
type WorkflowSigningSecrets struct {
	URL               string
	Current, Previous crypto.Secret
}

// OpenWorkflowEndpoint returns the address of an endpoint of the scope and the secrets that sign a call to it now.
func (q *Queries) OpenWorkflowEndpoint(ctx context.Context, scope TenantScope, endpointID string) (WorkflowSigningSecrets, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenWorkflowEndpoint")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return WorkflowSigningSecrets{}, fmt.Errorf("open workflow endpoint: %w", err)
	}
	args := sqlArgs{projectID, endpointID}
	var secrets WorkflowSigningSecrets
	var current, previous string
	err = q.db.QueryRow(ctx, `SELECT url, signing_secret,
			CASE WHEN previous_secret_expires_at > now() THEN previous_signing_secret ELSE '' END
		FROM workflow_endpoints WHERE project_id = $1 AND id = $2`+inEnvironment(&args, "environment_id", environmentID),
		args...).Scan(&secrets.URL, &current, &previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowSigningSecrets{}, ErrWorkflowNotFound
	}
	if err != nil {
		return WorkflowSigningSecrets{}, fmt.Errorf("open workflow endpoint: %w", err)
	}
	if secrets.Current, err = decryptWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, current); err != nil {
		return WorkflowSigningSecrets{}, err
	}
	if previous != "" {
		if secrets.Previous, err = decryptWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, previous); err != nil {
			return WorkflowSigningSecrets{}, err
		}
	}
	return secrets, nil
}
