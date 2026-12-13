//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// bigValueTable gives the test one connection with a temporary table shaped like
// a row that holds a big value: the value inline, or the reference with its size
// and hash. A temporary table stays invisible to the schema checks.
func bigValueTable(t *testing.T) *pgxpool.Conn {
	t.Helper()
	ctx := context.Background()
	conn, err := testDB.Pool.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), `DROP TABLE IF EXISTS pg_temp.big_value_rows`)
		conn.Release()
	})
	_, err = conn.Exec(ctx, `
		CREATE TEMPORARY TABLE big_value_rows (
			id          uuid PRIMARY KEY DEFAULT uuidv7(),
			result      jsonb,
			result_ref  text,
			result_size bigint,
			result_hash text,
			CHECK ((result IS NULL) <> (result_ref IS NULL))
		)`)
	require.NoError(t, err)
	return conn
}

func bigValueInsert(t *testing.T, tx pgx.Tx, value domain.StoredValue) string {
	t.Helper()
	var key, hash *string
	var size *int64
	if value.Ref != nil {
		key, size, hash = &value.Ref.Key, &value.Ref.Size, &value.Ref.SHA256
	}
	var id string
	err := tx.QueryRow(context.Background(), `
		INSERT INTO big_value_rows (result, result_ref, result_size, result_hash)
		VALUES ($1, $2, $3, $4) RETURNING id`,
		value.Inline, key, size, hash).Scan(&id)
	require.NoError(t, err)
	return id
}

func bigValueCommit(t *testing.T, conn *pgxpool.Conn, value domain.StoredValue) string {
	t.Helper()
	ctx := context.Background()
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	id := bigValueInsert(t, tx, value)
	require.NoError(t, tx.Commit(ctx))
	return id
}

func bigValueSelect(t *testing.T, conn *pgxpool.Conn, id string) domain.StoredValue {
	t.Helper()
	var inline []byte
	var key, hash *string
	var size *int64
	err := conn.QueryRow(context.Background(), `
		SELECT result, result_ref, result_size, result_hash FROM big_value_rows WHERE id = $1`, id).
		Scan(&inline, &key, &size, &hash)
	require.NoError(t, err)
	if key == nil {
		return domain.StoredValue{Inline: inline}
	}
	require.NotNil(t, size)
	require.NotNil(t, hash)
	return domain.StoredValue{Ref: &domain.ValueRef{Key: *key, Size: *size, SHA256: *hash}}
}

func bigValueRowCount(t *testing.T, conn *pgxpool.Conn) int {
	t.Helper()
	var count int
	require.NoError(t, conn.QueryRow(context.Background(), `SELECT count(*) FROM big_value_rows`).Scan(&count))
	return count
}

func TestDB080_BigValueRowKeepsReference(t *testing.T) {
	ctx := context.Background()
	conn := bigValueTable(t)
	values, fake := bigValueHarness(t)
	scope := bigValueScope("db080")

	t.Run("DB-080 above the limit the row holds the key, size and hash", func(t *testing.T) {
		value := bigValueJSON(domain.InlineValueLimit + 1)
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)

		// The object is there before any row refers to it.
		object, ok := fake.Object(bigValueBucket, placed.Ref.Key)
		require.True(t, ok)
		assert.Equal(t, "retention=30", object.Tagging)
		id := bigValueCommit(t, conn, placed)

		stored := bigValueSelect(t, conn, id)
		require.NotNil(t, stored.Ref)
		assert.Equal(t, *placed.Ref, *stored.Ref)
		assert.Nil(t, stored.Inline)

		got, err := values.Get(ctx, scope.ProjectID, stored)
		require.NoError(t, err)
		assert.Equal(t, value, got)
	})

	t.Run("DB-080 at the limit the row holds the value", func(t *testing.T) {
		value := bigValueJSON(domain.InlineValueLimit)
		placed, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		id := bigValueCommit(t, conn, placed)

		got, err := values.Get(ctx, scope.ProjectID, bigValueSelect(t, conn, id))
		require.NoError(t, err)
		assert.Equal(t, value, got)
		assert.Len(t, fake.Names(), 1, "only the value above the limit made an object")
	})
}

func TestDB081_BigValueRollbackLeavesNoDanglingRow(t *testing.T) {
	ctx := context.Background()
	conn := bigValueTable(t)
	values, fake := bigValueHarness(t)
	scope := bigValueScope("db081")
	value := bigValueJSON(domain.InlineValueLimit + 1)

	kept, err := values.Put(ctx, scope, value)
	require.NoError(t, err)
	keptID := bigValueCommit(t, conn, kept)

	t.Run("DB-081 a rollback after the upload leaves an expiring orphan and no row", func(t *testing.T) {
		orphan, err := values.Put(ctx, scope, value)
		require.NoError(t, err)
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		bigValueInsert(t, tx, orphan)
		require.NoError(t, tx.Rollback(ctx))

		assert.Equal(t, 1, bigValueRowCount(t, conn))
		object, ok := fake.Object(bigValueBucket, orphan.Ref.Key)
		require.True(t, ok)
		assert.Equal(t, "retention=30", object.Tagging, "a lifecycle rule can find and delete it")
		assert.NotEqual(t, kept.Ref.Key, orphan.Ref.Key)
	})

	t.Run("DB-081 a failed upload leaves no row and keeps what rows refer to", func(t *testing.T) {
		fake.Fail(errors.New("storage down"))
		placed, err := values.Put(ctx, scope, value)
		require.Error(t, err)
		assert.Zero(t, placed)
		fake.Fail(nil)

		assert.Equal(t, 1, bigValueRowCount(t, conn))
		got, err := values.Get(ctx, scope.ProjectID, bigValueSelect(t, conn, keptID))
		require.NoError(t, err)
		assert.Equal(t, value, got)
	})
}

func TestDB082_BigValueRowOutlivesItsObject(t *testing.T) {
	ctx := context.Background()
	conn := bigValueTable(t)
	values, fake := bigValueHarness(t)
	scope := store.BigValueScope{ProjectID: testutil.ID("db082"), RetentionDays: 7}
	value := bigValueJSON(domain.InlineValueLimit + 1)

	placed, err := values.Put(ctx, scope, value)
	require.NoError(t, err)
	id := bigValueCommit(t, conn, placed)

	t.Run("DB-082 a changed object is an integrity error", func(t *testing.T) {
		changed := bigValueJSON(len(value))
		changed[1] = 'b'
		fake.Replace(bigValueBucket, placed.Ref.Key, changed)

		got, err := values.Get(ctx, scope.ProjectID, bigValueSelect(t, conn, id))
		assert.Nil(t, got)
		var integrity *store.BigValueIntegrityError
		require.ErrorAs(t, err, &integrity)
		assert.Equal(t, store.BigValueHashMismatch, integrity.Problem)
	})

	t.Run("DB-082 a deleted object is unavailable", func(t *testing.T) {
		fake.Remove(bigValueBucket, placed.Ref.Key)

		got, err := values.Get(ctx, scope.ProjectID, bigValueSelect(t, conn, id))
		assert.Nil(t, got)
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, store.ErrBlobNotFound)
		assert.Equal(t, 1, bigValueRowCount(t, conn))
	})
}
