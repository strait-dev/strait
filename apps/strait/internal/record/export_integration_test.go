//go:build integration

package record_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/testutil"
)

func (f recordFixture) export(t *testing.T, project string, req record.ExportRequest) ([]domain.AuditEvent, record.ExportPage) {
	t.Helper()
	if req.To.IsZero() {
		req.To = farFuture()
	}
	var entries []domain.AuditEvent
	page, err := f.log.Export(f.ctx, projectScope(t, project), req, func(ev *domain.AuditEvent) error {
		entries = append(entries, *ev)
		return nil
	})
	require.NoError(t, err)
	return entries, page
}

func entrySeqs(entries []domain.AuditEvent) []int64 {
	seqs := make([]int64, len(entries))
	for i := range entries {
		seqs[i] = entries[i].Seq
	}
	return seqs
}

func TestExport(t *testing.T) {
	project := testutil.ID("record-export")

	t.Run("REC-092 a time range comes out in seq order with hashes and signatures", func(t *testing.T) {
		f := newRecordFixture(t)
		from := daysAgo(30)
		f.appendAt(t, project, from.Add(-time.Second))
		first := f.appendAt(t, project, from)
		f.appendAt(t, project, from.Add(time.Hour))
		f.appendAt(t, project, from.Add(2*time.Hour))
		f.appendAt(t, project, from.Add(2*time.Hour+time.Second))

		entries, page := f.export(t, project, record.ExportRequest{From: from, To: from.Add(2 * time.Hour)})

		require.Equal(t, []int64{2, 3, 4}, entrySeqs(entries))
		assert.Equal(t, 3, page.Count)
		assert.Empty(t, page.Next)
		assert.Equal(t, first.ID, entries[0].ID)
		for i := range entries {
			assert.NotEmpty(t, entries[i].EntryHash)
			assert.NotEmpty(t, entries[i].Signature)
			if i > 0 {
				assert.Equal(t, entries[i-1].EntryHash, entries[i].PreviousHash)
			}
		}
	})

	t.Run("REC-095 the exported signatures are the ones the verifier accepts", func(t *testing.T) {
		f := newRecordFixture(t)
		appended := f.append(t, project, 3)

		entries, _ := f.export(t, project, record.ExportRequest{})

		require.Len(t, entries, 3)
		for i := range entries {
			assert.Equal(t, appended[i].Signature, entries[i].Signature)
			assert.Equal(t, appended[i].EntryHash, entries[i].EntryHash)
		}
		f.requireValid(t, project, 3)

		f.exec(t, `UPDATE record_entries SET signature = repeat('0', 64) WHERE id = $1`, entries[1].ID)
		result := f.verify(t, project)
		assert.False(t, result.Valid)
		assert.Contains(t, result.Error, "signature mismatch")
	})

	t.Run("REC-100 a capped export says where to continue and the pages cover every entry once", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 5)

		var seqs []int64
		var sizes []int
		cursor := ""
		for range 5 {
			entries, page := f.export(t, project, record.ExportRequest{Cursor: cursor, Limit: 2})
			seqs = append(seqs, entrySeqs(entries)...)
			sizes = append(sizes, page.Count)
			cursor = page.Next
			if cursor == "" {
				break
			}
		}

		assert.Equal(t, []int64{1, 2, 3, 4, 5}, seqs)
		assert.Equal(t, []int{2, 2, 1}, sizes)
		assert.Empty(t, cursor)
	})

	t.Run("REC-100 a page that ends on the last entry has no cursor", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 4)

		_, first := f.export(t, project, record.ExportRequest{Limit: 2})
		_, second := f.export(t, project, record.ExportRequest{Cursor: first.Next, Limit: 2})

		assert.NotEmpty(t, first.Next)
		assert.Equal(t, 2, second.Count)
		assert.Empty(t, second.Next)
	})

	t.Run("REC-103 entries appended during an export are left out of every page", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 3)

		var seqs []int64
		page, err := f.log.Export(f.ctx, projectScope(t, project), record.ExportRequest{To: farFuture(), Limit: 2},
			func(ev *domain.AuditEvent) error {
				seqs = append(seqs, ev.Seq)
				f.append(t, project, 1)
				return nil
			})
		require.NoError(t, err)
		f.append(t, project, 2)
		rest, last := f.export(t, project, record.ExportRequest{Cursor: page.Next, Limit: 2})

		assert.Equal(t, []int64{1, 2}, seqs)
		assert.Equal(t, []int64{3}, entrySeqs(rest))
		assert.Empty(t, last.Next)
	})

	t.Run("a project with no chain exports nothing", func(t *testing.T) {
		f := newRecordFixture(t)

		entries, page := f.export(t, project, record.ExportRequest{})

		assert.Empty(t, entries)
		assert.Empty(t, page.Next)
	})

	t.Run("a cursor that Export did not return is refused", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 1)

		_, err := f.log.Export(f.ctx, projectScope(t, project), record.ExportRequest{To: farFuture(), Cursor: "9-1"},
			func(*domain.AuditEvent) error { return nil })

		require.ErrorIs(t, err, record.ErrInvalidCursor)
	})
}
