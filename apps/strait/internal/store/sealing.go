package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"strait/internal/crypto"
	"strait/internal/domain"
)

// ValueSealer seals and opens the values the store keeps in "_sealed" columns.
// The scope is the project and environment that own the value; the environment
// is empty for a value that belongs to the whole project. An envelope opens only
// under the scope that sealed it.
type ValueSealer interface {
	SealValue(ctx context.Context, scope crypto.KeyScope, plain []byte) (envelope []byte, keyVersion string, err error)
	OpenValue(ctx context.Context, scope crypto.KeyScope, envelope []byte) ([]byte, error)
	// OpenValues opens envelopes of one scope, in order, with as few key store
	// calls as it can. It returns every value or none, and a failure of one
	// envelope is a *crypto.BatchError naming it.
	OpenValues(ctx context.Context, scope crypto.KeyScope, envelopes [][]byte) ([][]byte, error)
}

// ErrSealerNotConfigured means a sealed value was written or read with no key
// provider configured. Nothing is stored or returned in plain text.
var ErrSealerNotConfigured = errors.New("sealing is not configured")

// ErrValueNotOpened means a stored value exists and could not be opened, as
// when the key store is unavailable. It wraps the cause.
var ErrValueNotOpened = errors.New("sealed value could not be opened")

// SetSealer sets what seals and opens sealed columns.
func (q *Queries) SetSealer(sealer ValueSealer) {
	q.sealer = sealer
}

// CanSeal reports whether sealed values can be written.
func (q *Queries) CanSeal() bool {
	return q.sealer != nil
}

func (q *Queries) sealValue(ctx context.Context, projectID, environmentID string, value crypto.Secret) (sealed []byte, keyID string, err error) {
	if q.sealer == nil {
		return nil, "", ErrSealerNotConfigured
	}
	scope := crypto.KeyScope{ProjectID: projectID, EnvironmentID: environmentID}
	if environmentID != "" {
		// Read on the caller's connection, so an environment created in this
		// transaction is visible. A failed lookup refuses the write rather than
		// sealing under the default key.
		if err := q.db.QueryRow(ctx,
			`SELECT COALESCE(kms_key_arn, '') FROM environments WHERE project_id = $1 AND id = $2`,
			projectID, environmentID,
		).Scan(&scope.KeyID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, "", ErrEnvironmentNotFound
			}
			return nil, "", fmt.Errorf("look up the environment key: %w", err)
		}
	}
	return q.sealUnder(ctx, scope, value)
}

// sealUnder seals for a caller that already knows the key of the scope.
func (q *Queries) sealUnder(ctx context.Context, scope crypto.KeyScope, value crypto.Secret) (sealed []byte, keyID string, err error) {
	if q.sealer == nil {
		return nil, "", ErrSealerNotConfigured
	}
	plain := value.Reveal()
	defer clear(plain)
	envelope, keyVersion, err := q.sealer.SealValue(ctx, scope, plain)
	if err != nil {
		return nil, "", fmt.Errorf("seal value: %w", err)
	}
	return envelope, keyVersion, nil
}

func (q *Queries) openValue(ctx context.Context, projectID, environmentID string, sealed domain.SealedValue) (crypto.Secret, error) {
	if q.sealer == nil {
		return crypto.Secret{}, fmt.Errorf("%w: %w", ErrValueNotOpened, ErrSealerNotConfigured)
	}
	plain, err := q.sealer.OpenValue(ctx, crypto.KeyScope{ProjectID: projectID, EnvironmentID: environmentID}, sealed.Reveal())
	if err != nil {
		return crypto.Secret{}, fmt.Errorf("%w: %w", ErrValueNotOpened, err)
	}
	defer clear(plain)
	return crypto.NewSecret(plain), nil
}

// openEnvironmentValues opens values of one project, each owned by the
// environment at the same position, in one batch per environment. The values
// come back in order. On failure none do, and failed is the position of the
// value at fault, or -1 when no single value is.
//
//nolint:cyclop,gocognit,gocyclo // Group by environment, open each batch, put the values back in order.
func (q *Queries) openEnvironmentValues(
	ctx context.Context, projectID string, environmentIDs []string, sealed []domain.SealedValue,
) (values []crypto.Secret, failed int, err error) {
	if len(sealed) == 0 {
		// Empty, not nil: a caller indexes the result by the positions of its own, equally empty, list.
		return []crypto.Secret{}, -1, nil
	}
	if q.sealer == nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrValueNotOpened, ErrSealerNotConfigured)
	}

	var order []string
	positions := make(map[string][]int, 1)
	for i, environmentID := range environmentIDs {
		if _, seen := positions[environmentID]; !seen {
			order = append(order, environmentID)
		}
		positions[environmentID] = append(positions[environmentID], i)
	}

	values = make([]crypto.Secret, len(sealed))
	for _, environmentID := range order {
		at := positions[environmentID]
		envelopes := make([][]byte, len(at))
		for i, position := range at {
			envelopes[i] = sealed[position].Reveal()
		}
		plains, openErr := q.sealer.OpenValues(ctx, crypto.KeyScope{ProjectID: projectID, EnvironmentID: environmentID}, envelopes)
		if openErr == nil && len(plains) != len(envelopes) {
			openErr = fmt.Errorf("sealer returned %d values for %d envelopes", len(plains), len(envelopes))
		}
		if openErr != nil {
			failed = -1
			var batchErr *crypto.BatchError
			if errors.As(openErr, &batchErr) && batchErr.Index >= 0 && batchErr.Index < len(at) {
				failed, openErr = at[batchErr.Index], batchErr.Err
			}
			for _, value := range values {
				value.Destroy()
			}
			return nil, failed, fmt.Errorf("%w: %w", ErrValueNotOpened, openErr)
		}
		for i, position := range at {
			values[position] = crypto.NewSecret(plains[i])
			clear(plains[i])
		}
	}
	return values, -1, nil
}

// ErrProjectDeleted means a write named a project that is soft-deleted.
var ErrProjectDeleted = errors.New("project is deleted")

// requireWritableProject refuses a write into a soft-deleted project. The
// rows of a deleted project are hidden and await the purge, so a new one would
// outlive it unseen.
const requireWritableProjectSQL = `SELECT EXISTS (SELECT 1 FROM projects WHERE id = $1 AND deleted_at IS NOT NULL)`

func (q *Queries) requireWritableProject(ctx context.Context, projectID string) error {
	var deleted bool
	if err := q.db.QueryRow(ctx, requireWritableProjectSQL, projectID).Scan(&deleted); err != nil {
		return fmt.Errorf("check project is writable: %w", err)
	}
	if deleted {
		return ErrProjectDeleted
	}
	return nil
}
