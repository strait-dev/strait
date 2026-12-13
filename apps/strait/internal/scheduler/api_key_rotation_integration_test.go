//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// impatientRotations finishes each rotation with a short lock timeout, and calls unanswered after the first
// try that the database did not answer.
type impatientRotations struct {
	*store.Queries

	pool       *pgxpool.Pool
	unanswered func()
	tries      int
}

func (k *impatientRotations) FinishAPIKeyRotation(
	ctx context.Context, scope store.ProjectScope, oldKeyID, newKeyID string, graceExpiresAt time.Time, entry domain.AuditEvent,
) error {
	k.tries++
	tx, err := k.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '100ms'`); err != nil {
		return err
	}
	if err := store.New(tx).FinishAPIKeyRotation(ctx, scope, oldKeyID, newKeyID, graceExpiresAt, entry); err != nil {
		k.unanswered()
		return err
	}
	return tx.Commit(ctx)
}

func TestAutoRotateAPIKeysInOneTransaction(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "scheduler-key-rotation")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(ctx) })
	q := store.New(db.Pool)
	refuse := func(t *testing.T, table, when string) func() {
		t.Helper()
		_, err := db.Pool.Exec(ctx, `
			CREATE OR REPLACE FUNCTION test_refuse_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'write refused'; END $$`)
		require.NoError(t, err)
		_, err = db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_write BEFORE INSERT OR UPDATE ON `+table+`
			FOR EACH ROW WHEN (`+when+`) EXECUTE FUNCTION test_refuse_write()`)
		require.NoError(t, err)
		return func() {
			_, err := db.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS test_refuse_write ON `+table)
			assert.NoError(t, err)
		}
	}

	for name, revokeRefused := range map[string]bool{"and revokes it": false, "even when it cannot be revoked": true} {
		t.Run("SEC-101 a rotation whose event is refused is made by a later pass and leaves no other valid key, "+name, func(t *testing.T) {
			require.NoError(t, db.CleanTables(ctx))
			project := testutil.ID("rotate")
			require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-1", Name: "rotate"}))
			days, due := 30, time.Now().Add(-time.Hour)
			expires := time.Now().Add(20 * 24 * time.Hour).Truncate(time.Microsecond)
			old := &domain.APIKey{
				ProjectID: project, Name: "deploy", KeyHash: testutil.ID("hash"), KeyPrefix: "strait_old12", Scopes: []string{"jobs:read"},
				ExpiresAt: &expires, RotationIntervalDays: &days, NextRotationAt: &due,
				RotationWebhookURL: rotationWebhookURLForTest(t), RotationWebhookSecret: rotationWebhookSecretForTest(),
			}
			require.NoError(t, q.CreateAPIKey(ctx, old))
			scope, err := store.NewProjectScope(project)
			require.NoError(t, err)
			r := newSignedAutoRotateReaper(q)
			r.rotationWebhookClient = successfulRotationWebhookClient()

			allow := []func(){refuse(t, "record_entries", "true")}
			if revokeRefused {
				allow = append(allow, refuse(t, "api_keys", "NEW.revoked_at IS NOT NULL"))
			}
			r.autoRotateAPIKeys(ctx)
			for _, f := range allow {
				f()
			}

			got, err := q.GetAPIKeyByID(ctx, scope, old.ID)
			require.NoError(t, err)
			assert.Empty(t, got.ReplacedByKeyID, "the key is not marked without its event")
			assert.Nil(t, got.GraceExpiresAt)

			r.autoRotateAPIKeys(ctx)

			got, err = q.GetAPIKeyByID(ctx, scope, old.ID)
			require.NoError(t, err)
			require.NotEmpty(t, got.ReplacedByKeyID, "a later pass rotates it")
			rows, err := db.Pool.Query(ctx, `
				SELECT id::text FROM api_keys
				WHERE project_id = $1 AND id <> $2 AND revoked_at IS NULL`, project, old.ID)
			require.NoError(t, err)
			defer rows.Close()
			var valid []string
			for rows.Next() {
				var id string
				require.NoError(t, rows.Scan(&id))
				valid = append(valid, id)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, []string{got.ReplacedByKeyID}, valid, "only the marked replacement works")
			replacement, err := q.GetAPIKeyByID(ctx, scope, got.ReplacedByKeyID)
			require.NoError(t, err)
			assert.WithinDuration(t, expires, *replacement.ExpiresAt, time.Second, "the replacement keeps the life of the key")
			var events int
			require.NoError(t, db.Pool.QueryRow(ctx, `
				SELECT count(*) FROM record_entries
				WHERE project_id = $1 AND action = 'api_key.auto_rotated' AND subject_id = $2`, project, old.ID).Scan(&events))
			assert.Equal(t, 1, events)
		})
	}

	t.Run("SEC-103 a key that was delivered works after another writer held the chain past the lock timeout", func(t *testing.T) {
		require.NoError(t, db.CleanTables(ctx))
		project := testutil.ID("rotate")
		require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-1", Name: "rotate"}))
		days, due, expires := 30, time.Now().Add(-time.Hour), time.Now().Add(20*24*time.Hour)
		old := &domain.APIKey{
			ProjectID: project, Name: "deploy", KeyHash: testutil.ID("hash"), KeyPrefix: "strait_old12", Scopes: []string{"jobs:read"},
			ExpiresAt: &expires, RotationIntervalDays: &days, NextRotationAt: &due,
			RotationWebhookURL: rotationWebhookURLForTest(t), RotationWebhookSecret: rotationWebhookSecretForTest(),
		}
		require.NoError(t, q.CreateAPIKey(ctx, old))
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)

		tx, err := db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `LOCK TABLE record_heads IN EXCLUSIVE MODE`)
		require.NoError(t, err)
		keys := &impatientRotations{Queries: store.New(db.Pool), pool: db.Pool, unanswered: func() { _ = tx.Rollback(ctx) }}
		r := newSignedAutoRotateReaper(keys)
		r.rotationWebhookClient = successfulRotationWebhookClient()
		r.autoRotateAPIKeys(ctx)

		assert.Equal(t, 2, keys.tries)
		got, err := q.GetAPIKeyByID(ctx, scope, old.ID)
		require.NoError(t, err)
		require.NotEmpty(t, got.ReplacedByKeyID)
		replacement, err := q.GetAPIKeyByID(ctx, scope, got.ReplacedByKeyID)
		require.NoError(t, err)
		assert.Nil(t, replacement.RevokedAt)
	})

	t.Run("SEC-101 a finished rotation keeps its replacement when it is abandoned or finished again", func(t *testing.T) {
		require.NoError(t, db.CleanTables(ctx))
		project := testutil.ID("rotate")
		require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-1", Name: "rotate"}))
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		key := func(name string) *domain.APIKey {
			return &domain.APIKey{ProjectID: project, Name: name, KeyHash: testutil.ID("hash-" + name), KeyPrefix: "strait_old12", Scopes: []string{"jobs:read"}}
		}
		entry := domain.AuditEvent{Action: "api_key.auto_rotated", ActorType: "system", ActorID: "scheduler", ResourceType: "api_key"}
		grace := time.Now().Add(time.Hour)
		old, first, second := key("old"), key("first"), key("second")
		require.NoError(t, q.CreateAPIKey(ctx, old))
		require.NoError(t, q.StartAPIKeyRotation(ctx, scope, old.ID, first))
		require.NoError(t, q.StartAPIKeyRotation(ctx, scope, old.ID, second))

		require.ErrorIs(t, q.FinishAPIKeyRotation(ctx, scope, old.ID, first.ID, grace, entry), store.ErrAPIKeyNotRotatable,
			"the rotation that a later one replaced")
		require.NoError(t, q.FinishAPIKeyRotation(ctx, scope, old.ID, second.ID, grace, entry))
		require.NoError(t, q.FinishAPIKeyRotation(ctx, scope, old.ID, second.ID, grace, entry), "the caller may have lost the answer")
		require.NoError(t, q.AbandonAPIKeyRotation(ctx, scope, old.ID, second.ID), "the caller may have lost the answer")
		require.ErrorIs(t, q.StartAPIKeyRotation(ctx, scope, old.ID, key("third")), store.ErrAPIKeyNotRotatable)

		for id, revoked := range map[string]bool{old.ID: false, first.ID: true, second.ID: false} {
			got, err := q.GetAPIKeyByID(ctx, scope, id)
			require.NoError(t, err)
			assert.Equal(t, revoked, got.RevokedAt != nil, got.Name)
		}
		var keys, events int
		require.NoError(t, db.Pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM api_keys WHERE project_id = $1), (SELECT count(*) FROM record_entries WHERE project_id = $1)`,
			project).Scan(&keys, &events))
		assert.Equal(t, 3, keys)
		assert.Equal(t, 1, events, "a refused finish stores no event")
	})
}
