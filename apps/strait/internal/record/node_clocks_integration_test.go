//go:build integration

package record_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/record"
	"strait/internal/testutil"
)

// REC-130: nodes with clocks that disagree append to one chain. The sequence orders the chain, whatever the times say:
// it verifies, and an export in pages holds every entry once and in that order.
func TestREC130_NodesWithDifferentClocksShareOneChain(t *testing.T) {
	f := newRecordFixture(t)
	project := testutil.ID("record-clocks")
	now := time.Now().UTC().Truncate(time.Microsecond)
	behind := now.Add(-10 * time.Minute)
	want := make([]string, 0, 6)
	for i := range 3 {
		step := time.Duration(i) * time.Second
		want = append(want, f.appendAt(t, project, now.Add(step)).ID, f.appendAt(t, project, behind.Add(step)).ID)
	}

	f.requireValid(t, project, len(want))
	entries := f.entries(t, project)
	require.Len(t, entries, len(want))
	require.True(t, entries[1].CreatedAt.Before(entries[0].CreatedAt), "the times go back within the chain")

	var ids []string
	var seqs []int64
	cursor := ""
	for range want {
		page, next := f.export(t, project, record.ExportRequest{Cursor: cursor, Limit: 2})
		seqs = append(seqs, entrySeqs(page)...)
		for i := range page {
			ids = append(ids, page[i].ID)
		}
		if cursor = next.Next; cursor == "" {
			break
		}
	}
	assert.Equal(t, []int64{1, 2, 3, 4, 5, 6}, seqs)
	assert.Equal(t, want, ids)
}
