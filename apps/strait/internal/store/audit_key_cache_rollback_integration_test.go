//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestRecordKeyOfARolledBackAppendIsForgotten proves that a key a transaction made and did not
// commit never signs an entry. Two processes run while INTERNAL_SECRET changes, so they derive
// different keys for the same epoch: the one that commits is the key of the epoch.
func TestRecordKeyOfARolledBackAppendIsForgotten(t *testing.T) {
	ctx := t.Context()
	process := func(secret string) *store.Queries {
		q := store.NewWithContextRouting(testDB.Pool)
		q.SetSecretEncryptionKey(testEncKey)
		root, err := store.DeriveAuditSigningKey(secret)
		require.NoError(t, err)
		q.SetAuditSigningKey(root)
		return q
	}
	undone := errors.New("the change was refused")
	record := func(ctx context.Context, q *store.Queries, projectID string) error {
		return q.AppendAuditEvents(ctx, &domain.AuditEvent{
			ProjectID: projectID, ActorID: "a", ActorType: "user", Action: "job.created", ResourceType: "job", ResourceID: "j",
		})
	}
	rotate := func(ctx context.Context, q *store.Queries, projectID string) error {
		_, err := q.RotateAuditSigningKey(ctx, projectID, "a")
		return err
	}
	// inRequest runs change on the transaction of a request, as the API's middleware binds it.
	inRequest := func(t *testing.T, change func(ctx context.Context, tx pgx.Tx) error) error {
		t.Helper()
		return pgx.BeginFunc(ctx, testDB.Pool, func(tx pgx.Tx) error {
			return change(store.ContextWithTx(ctx, tx), tx)
		})
	}

	cases := []struct {
		name string
		// entries is how many entries the chain has before the change that is undone.
		entries int
		undo    func(t *testing.T, q *store.Queries, projectID string)
		// change is what the other process commits after it.
		change func(ctx context.Context, q *store.Queries, projectID string) error
	}{
		{
			name: "REC-120 the first append of a project", change: record,
			undo: func(t *testing.T, q *store.Queries, projectID string) {
				t.Helper()
				require.ErrorIs(t, q.WithTxQueries(ctx, func(tx *store.Queries) error {
					require.NoError(t, record(ctx, tx, projectID))
					return undone
				}), undone)
			},
		},
		{
			name: "REC-121 the first append on the transaction of a request, and one more", change: record,
			undo: func(t *testing.T, q *store.Queries, projectID string) {
				t.Helper()
				require.ErrorIs(t, inRequest(t, func(ctx context.Context, _ pgx.Tx) error {
					require.NoError(t, record(ctx, q, projectID))
					require.NoError(t, record(ctx, q, projectID))
					return undone
				}), undone)
			},
		},
		{
			name: "REC-121 the first append in a savepoint of a request that commits", change: record,
			undo: func(t *testing.T, q *store.Queries, projectID string) {
				t.Helper()
				require.NoError(t, inRequest(t, func(ctx context.Context, tx pgx.Tx) error {
					require.ErrorIs(t, store.WithSavepoint(ctx, tx, func(ctx context.Context, _ store.DBTX) error {
						require.NoError(t, record(ctx, q, projectID))
						return undone
					}), undone)
					return nil
				}))
			},
		},
		{
			name: "REC-122 a rotation to a new epoch", entries: 1, change: rotate,
			undo: func(t *testing.T, q *store.Queries, projectID string) {
				t.Helper()
				require.ErrorIs(t, inRequest(t, func(ctx context.Context, _ pgx.Tx) error {
					require.NoError(t, rotate(ctx, q, projectID))
					return undone
				}), undone)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mustClean(t, ctx)
			before, after := process("secret-before"), process("secret-after")
			projectID := testutil.ID("proj-key-cache")
			for range tc.entries {
				require.NoError(t, record(ctx, before, projectID))
			}

			tc.undo(t, before, projectID)
			require.NoError(t, tc.change(ctx, after, projectID))
			require.NoError(t, record(ctx, before, projectID))

			for _, q := range []*store.Queries{before, after} {
				result, err := q.VerifyAuditChain(ctx, projectID)
				require.NoError(t, err)
				assert.True(t, result.Valid, "%+v", result)
				assert.Equal(t, tc.entries+2, result.EventsChecked)
			}
		})
	}
}
