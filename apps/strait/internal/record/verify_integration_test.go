//go:build integration

package record_test

import (
	"testing"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const verifiedCheckpointSeq = `
	SELECT COALESCE(MAX(seq), 0) FROM record_checkpoints WHERE project_id = $1 AND kind = 'verified'`

func (f recordFixture) checkpoint(t *testing.T, project string) *domain.AuditChainVerification {
	t.Helper()
	result, err := f.log.Verify(f.ctx, projectScope(t, project), true)
	require.NoError(t, err)
	return result
}

func TestCheckpointingVerify(t *testing.T) {
	project := testutil.ID("record-verify")

	t.Run("REC-066 a warm run checks the whole chain again and moves the checkpoint", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 3)
		require.True(t, f.checkpoint(t, project).Valid)
		assert.Equal(t, 3, f.count(t, verifiedCheckpointSeq, project))
		f.append(t, project, 2)

		result := f.checkpoint(t, project)

		assert.True(t, result.Valid, result.Error)
		assert.True(t, result.Incremental)
		assert.Equal(t, 5, result.EventsChecked)
		assert.Equal(t, 5, f.count(t, verifiedCheckpointSeq, project))
	})

	t.Run("REC-067 tampering before the checkpoint is still found", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := f.append(t, project, 4)
		require.True(t, f.checkpoint(t, project).Valid)

		f.exec(t, `UPDATE record_entries SET actor_id = 'someone-else' WHERE id = $1`, entries[1].ID)

		result := f.checkpoint(t, project)
		assert.False(t, result.Valid)
		assert.Equal(t, entries[1].ID, result.BrokenAtID)
	})

	t.Run("REC-068 a failed run leaves the checkpoint and gives the same answer again", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 3)
		require.True(t, f.checkpoint(t, project).Valid)
		tail := f.append(t, project, 2)[1]
		f.exec(t, `UPDATE record_entries SET data = '{"tampered":true}' WHERE id = $1`, tail.ID)

		first := f.checkpoint(t, project)
		second := f.checkpoint(t, project)

		assert.False(t, first.Valid)
		assert.Equal(t, first.BrokenAtID, second.BrokenAtID)
		assert.Equal(t, 3, f.count(t, verifiedCheckpointSeq, project))
	})

	t.Run("REC-069 after the checkpointed entry is trimmed the check starts at the anchor", func(t *testing.T) {
		f := newRecordFixture(t)
		for range 3 {
			f.appendAt(t, project, daysAgo(400))
		}
		require.True(t, f.checkpoint(t, project).Valid)
		f.append(t, project, 1)
		require.EqualValues(t, 3, f.trim(t, project, daysAgo(365)).Deleted)

		result := f.checkpoint(t, project)

		assert.True(t, result.Valid, result.Error)
		assert.Equal(t, 2, result.EventsChecked, "the survivor and the retention entry")
		assert.Equal(t, 5, f.count(t, verifiedCheckpointSeq, project))
	})
}
