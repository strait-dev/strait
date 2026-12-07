//go:build integration

package record_test

import (
	"testing"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProjectsHaveSeparateChains(t *testing.T) {
	projectA := testutil.ID("record-tenant-a")
	projectB := testutil.ID("record-tenant-b")

	t.Run("REC-105 appends to one project leave the other's head alone", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectB, 2)
		before, err := f.queries.GetRecordHead(f.ctx, projectScope(t, projectB))
		require.NoError(t, err)

		entries := f.append(t, projectA, 3)

		after, err := f.queries.GetRecordHead(f.ctx, projectScope(t, projectB))
		require.NoError(t, err)
		assert.Equal(t, before, after)
		assert.EqualValues(t, 1, entries[0].Seq, "each chain starts at one")
		headA, err := f.queries.GetRecordHead(f.ctx, projectScope(t, projectA))
		require.NoError(t, err)
		assert.Equal(t, store.RecordHead{Seq: 3, Hash: entries[2].EntryHash}, headA)
	})

	t.Run("REC-105 verify and export read one project only", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectA, 3)
		foreign := f.append(t, projectB, 2)
		f.exec(t, `UPDATE record_entries SET actor_id = 'edited' WHERE id = $1`, foreign[0].ID)

		f.requireValid(t, projectA, 3)
		assert.False(t, f.verify(t, projectB).Valid)

		entries, _ := f.export(t, projectA, record.ExportRequest{})
		require.Len(t, entries, 3)
		for i := range entries {
			assert.Equal(t, projectA, entries[i].ProjectID)
		}
	})

	t.Run("REC-099 an entry cannot be appended to another project through a scope", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectB, 1)
		entry := newEntry(1)
		entry.ProjectID = projectB

		err := f.log.Append(f.ctx, projectScope(t, projectA), entry)

		require.ErrorIs(t, err, store.ErrScopeMismatch)
		f.requireValid(t, projectB, 1)
	})

	t.Run("REC-099 another project's export holds nothing of this one", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectA, 3)

		entries, page := f.export(t, projectB, record.ExportRequest{})

		assert.Empty(t, entries)
		assert.Empty(t, page.Next)
	})

	t.Run("REC-099 a cursor taken from another project reads only the caller's chain", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectA, 3)
		_, page := f.export(t, projectA, record.ExportRequest{Limit: 1})
		require.NotEmpty(t, page.Next)

		entries, _ := f.export(t, projectB, record.ExportRequest{Cursor: page.Next})

		assert.Empty(t, entries)
	})

	t.Run("REC-105 the app role sees only the scoped project's rows", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, projectA, 2)
		f.append(t, projectB, 2)

		f.asAppRole(t, projectA, func(tx pgx.Tx) {
			for _, table := range []string{"record_entries", "record_heads"} {
				var foreign int
				require.NoError(t, tx.QueryRow(f.ctx,
					`SELECT count(*) FROM `+table+` WHERE project_id = $1`, projectB).Scan(&foreign))
				assert.Zero(t, foreign, table)
			}
		})
	})

	t.Run("REC-105 an empty scope is refused", func(t *testing.T) {
		f := newRecordFixture(t)
		var none store.ProjectScope

		appendErr := f.log.Append(f.ctx, none, newEntry(1))
		_, verifyErr := f.log.Verify(f.ctx, none, false)
		_, exportErr := f.log.Export(f.ctx, none, record.ExportRequest{}, func(*domain.AuditEvent) error { return nil })

		require.ErrorIs(t, appendErr, store.ErrMissingScope)
		require.ErrorIs(t, verifyErr, store.ErrMissingScope)
		require.ErrorIs(t, exportErr, store.ErrMissingScope)
	})
}
