package store

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"golang.org/x/crypto/hkdf"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// ProjectRedaction is what hiding the secrets of a project in its own data takes.
type ProjectRedaction struct {
	// Key hashes hidden values. It is empty on a server without an internal secret.
	Key crypto.Secret
	// HiddenFields are the paths the project hides.
	HiddenFields []string
	// Sealed are the opened secrets, environment variables and connection tokens of the project.
	Sealed []crypto.Secret
}

// GetProjectRedaction returns the hidden fields of a project and opens every sealed value it has,
// in all its environments: a step can pass on a value that another job was given. One value that
// cannot be opened fails the call, so no caller goes on without it.
func (q *Queries) GetProjectRedaction(ctx context.Context, scope ProjectScope) (ProjectRedaction, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetProjectRedaction")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return ProjectRedaction{}, fmt.Errorf("get project redaction: %w", err)
	}
	settings, err := q.GetProjectSettings(ctx, scope)
	if err != nil {
		return ProjectRedaction{}, fmt.Errorf("get project redaction: %w", err)
	}
	key, err := q.getHiddenFieldKey(projectID)
	if err != nil {
		return ProjectRedaction{}, fmt.Errorf("get project redaction: %w", err)
	}
	sealed, err := q.listOpenedValues(ctx, projectID)
	if err != nil {
		return ProjectRedaction{}, fmt.Errorf("get project redaction: %w", err)
	}
	return ProjectRedaction{Key: key, HiddenFields: settings.HiddenFields, Sealed: sealed}, nil
}

func (q *Queries) listOpenedValues(ctx context.Context, projectID string) ([]crypto.Secret, error) {
	rows, err := q.db.Query(ctx, `
		SELECT COALESCE(environment_id::text, ''), value_sealed FROM secrets WHERE project_id = $1
		UNION ALL
		SELECT environment_id::text, tokens_sealed FROM connections WHERE project_id = $1 AND tokens_sealed IS NOT NULL`,
		projectID)
	if err != nil {
		return nil, fmt.Errorf("list sealed values: %w", err)
	}
	var environmentIDs []string
	var envelopes []domain.SealedValue
	var environmentID string
	var envelope []byte
	if _, err := pgx.ForEachRow(rows, []any{&environmentID, &envelope}, func() error {
		environmentIDs = append(environmentIDs, environmentID)
		envelopes = append(envelopes, domain.NewSealedValue(envelope))
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list sealed values: %w", err)
	}
	values, _, err := q.openEnvironmentValues(ctx, projectID, environmentIDs, envelopes)
	if err != nil {
		return nil, fmt.Errorf("open sealed values: %w", err)
	}
	return values, nil
}

// getHiddenFieldKey derives the project's key for crypto.HashHiddenField, apart from the key that the
// Record hashes hidden values with. It is empty when the server has no internal secret.
func (q *Queries) getHiddenFieldKey(projectID string) (crypto.Secret, error) {
	if q.auditSigningKey == nil {
		return crypto.Secret{}, nil
	}
	key := make([]byte, crypto.HiddenFieldKeySize)
	defer clear(key)
	reader := hkdf.New(sha256.New, q.auditSigningKey, []byte("debug-hidden-field:project:"+projectID), nil)
	if _, err := io.ReadFull(reader, key); err != nil {
		return crypto.Secret{}, fmt.Errorf("derive hidden field key: %w", err)
	}
	return crypto.NewSecret(key), nil
}
