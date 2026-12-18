//go:build integration

package record_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

const insertCopyOfEntry = `
	INSERT INTO record_entries (project_id, seq, action, data, data_hash, prev_hash, entry_hash, signature, created_at)
	SELECT project_id, $2, action, data, data_hash, prev_hash, entry_hash, signature, created_at
	FROM record_entries WHERE id = $1`

func TestTamperingIsFound(t *testing.T) {
	project := testutil.ID("record-tamper")

	edits := []struct {
		name string
		edit string
	}{
		{name: "REC-049 an entry's data is edited", edit: `UPDATE record_entries SET data = '{"tampered":true}' WHERE id = $1`},
		{name: "REC-050 an entry's time is shifted by a second", edit: `UPDATE record_entries SET created_at = created_at + interval '1 second' WHERE id = $1`},
	}
	for _, tc := range edits {
		t.Run(tc.name, func(t *testing.T) {
			f := newRecordFixture(t)
			entries := f.append(t, project, 5)
			f.requireValid(t, project, 5)

			f.exec(t, tc.edit, entries[2].ID)

			result := f.verify(t, project)
			assert.False(t, result.Valid)
			assert.Equal(t, entries[2].ID, result.BrokenAtID)
		})
	}

	t.Run("REC-051 a middle entry is deleted", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 5)

		f.exec(t, `DELETE FROM record_entries WHERE id = $1`, entries[2].ID)

		result := f.verify(t, project)
		assert.False(t, result.Valid)
		assert.Equal(t, entries[3].ID, result.BrokenAtID)
	})

	t.Run("REC-052 a forged entry is inserted at the end and the head moved to it", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 3)

		f.exec(t, `
			INSERT INTO record_entries (project_id, seq, action, data_hash, prev_hash, entry_hash, signature)
			VALUES ($1, 4, 'job.created', repeat('f', 64), $2, repeat('e', 64), repeat('d', 64))`,
			project, entries[2].EntryHash)
		f.exec(t, `UPDATE record_heads SET last_seq = 4, last_hash = repeat('e', 64) WHERE project_id = $1`, project)

		assert.False(t, f.verify(t, project).Valid)
	})

	t.Run("REC-053 two entries swap places", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 4)

		f.exec(t, `UPDATE record_entries SET seq = 1000 WHERE id = $1`, entries[1].ID)
		f.exec(t, `UPDATE record_entries SET seq = 2 WHERE id = $1`, entries[2].ID)
		f.exec(t, `UPDATE record_entries SET seq = 3 WHERE id = $1`, entries[1].ID)

		result := f.verify(t, project)
		assert.False(t, result.Valid)
		assert.Equal(t, entries[2].ID, result.BrokenAtID, "the first place that holds the wrong entry")
		assert.Contains(t, result.Error, "prev_hash")
	})

	t.Run("REC-056 the oldest entries are deleted with no anchor", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 5)

		f.exec(t, `DELETE FROM record_entries WHERE project_id = $1 AND seq <= 2`, project)

		assert.False(t, f.verify(t, project).Valid)
	})

	t.Run("REC-057 more entries are deleted after a real anchor", func(t *testing.T) {
		f := newRecordFixture(t)
		for range 3 {
			f.appendAt(t, project, daysAgo(400))
		}
		f.append(t, project, 2)
		require.EqualValues(t, 3, f.trim(t, project, daysAgo(365)).Deleted)
		require.True(t, f.verify(t, project).Valid)

		f.exec(t, `DELETE FROM record_entries WHERE project_id = $1 AND seq = 4`, project)

		assert.False(t, f.verify(t, project).Valid)
	})

	// The anchor still names the right entry and the rest of the chain is whole, so only the
	// check of its signature can find it.
	t.Run("REC-123 a retention anchor with the right hash and a forged signature", func(t *testing.T) {
		f := newRecordFixture(t)
		for range 3 {
			f.appendAt(t, project, daysAgo(400))
		}
		f.append(t, project, 2)
		require.EqualValues(t, 3, f.trim(t, project, daysAgo(365)).Deleted)
		require.True(t, f.verify(t, project).Valid)

		f.exec(t, `UPDATE record_checkpoints SET signature = repeat('d', 64) WHERE project_id = $1 AND kind = 'retention_anchor'`, project)

		result := f.verify(t, project)
		assert.False(t, result.Valid)
		assert.Contains(t, result.Error, "retention anchor at seq 3: signature mismatch")
	})

	t.Run("a cut off tail is found by the head", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 3)

		f.exec(t, `DELETE FROM record_entries WHERE project_id = $1 AND seq = 3`, project)

		assert.False(t, f.verify(t, project).Valid)
	})

	t.Run("REC-058 a second entry with the same seq is refused", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 3)

		_, err := recordDB.Pool.Exec(f.ctx, insertCopyOfEntry, entries[1].ID, 2)

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "23505", pgErr.Code)
		f.requireValid(t, project, 3)
	})

	t.Run("REC-058 a duplicate forced past the index is reported as a fork", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 3)
		f.exec(t, `DROP INDEX record_entries_project_seq`)
		t.Cleanup(func() {
			ctx := context.Background()
			_, err := recordDB.Pool.Exec(ctx, `DELETE FROM record_entries`)
			require.NoError(t, err)
			_, err = recordDB.Pool.Exec(ctx, `CREATE UNIQUE INDEX record_entries_project_seq ON record_entries (project_id, seq)`)
			require.NoError(t, err)
		})

		f.exec(t, insertCopyOfEntry, entries[1].ID, 2)

		result := f.verify(t, project)
		assert.False(t, result.Valid)
		assert.Contains(t, result.Error, "fork")
	})
}
