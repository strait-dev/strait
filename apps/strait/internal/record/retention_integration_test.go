//go:build integration

package record_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	entryCount  = `SELECT count(*) FROM record_entries WHERE project_id = $1`
	anchorCount = `SELECT count(*) FROM record_checkpoints WHERE project_id = $1 AND kind = 'retention_anchor'`
)

func TestRetentionTrim(t *testing.T) {
	project := testutil.ID("record-retention")

	t.Run("REC-080 REC-081 the oldest entries go, an anchor is written, and the chain verifies", func(t *testing.T) {
		f := newRecordFixture(t)
		old := make([]domain.AuditEvent, 0, 3)
		for range 3 {
			old = append(old, f.appendAt(t, project, daysAgo(400)))
		}
		f.append(t, project, 2)

		trim := f.trim(t, project, daysAgo(365))

		assert.EqualValues(t, 3, trim.Deleted)
		assert.EqualValues(t, 3, trim.AnchorSeq)
		var anchorHash string
		require.NoError(t, recordDB.Pool.QueryRow(f.ctx,
			`SELECT entry_hash FROM record_checkpoints WHERE project_id = $1 AND kind = 'retention_anchor' AND seq = 3`,
			project).Scan(&anchorHash))
		assert.Equal(t, old[2].EntryHash, anchorHash)

		entries := f.entries(t, project)
		require.Len(t, entries, 3)
		assert.EqualValues(t, 4, entries[0].Seq)
		assert.Equal(t, domain.AuditActionRetentionTrimmed, entries[2].Action)
		var details map[string]any
		require.NoError(t, json.Unmarshal(entries[2].Details, &details))
		for _, key := range domain.AuditActionSchemas[domain.AuditActionRetentionTrimmed].Required {
			assert.Contains(t, details, key, "the schema requires a key the trim writes")
		}
		assert.EqualValues(t, 3, details["anchor_seq"])
		assert.Equal(t, anchorHash, details["anchor_hash"])
		result := f.verify(t, project)
		assert.True(t, result.Valid, result.Error)
		assert.Equal(t, old[2].EntryHash, result.ChainStart)
	})

	t.Run("REC-082 with nothing past the cutoff no anchor is written", func(t *testing.T) {
		f := newRecordFixture(t)
		f.append(t, project, 3)

		trim := f.trim(t, project, daysAgo(365))

		assert.Zero(t, trim.Deleted)
		assert.Zero(t, f.count(t, anchorCount, project))
		assert.Equal(t, 3, f.count(t, entryCount, project))
	})

	t.Run("REC-083 when the retention entry cannot be written nothing is removed", func(t *testing.T) {
		f := newRecordFixture(t)
		for range 3 {
			f.appendAt(t, project, daysAgo(400))
		}
		f.exec(t, `CREATE FUNCTION record_test_refuse() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
		f.exec(t, `CREATE TRIGGER record_test_refuse BEFORE INSERT ON event_outbox
			FOR EACH ROW WHEN (NEW.topic = 'record.appended') EXECUTE FUNCTION record_test_refuse()`)
		defer func() {
			f.exec(t, `DROP TRIGGER record_test_refuse ON event_outbox`)
			f.exec(t, `DROP FUNCTION record_test_refuse()`)
		}()

		_, err := record.NewRetention(f.queries, f.queries, 365).Run(f.ctx)

		require.Error(t, err)
		assert.Equal(t, 3, f.count(t, entryCount, project))
		assert.Zero(t, f.count(t, anchorCount, project))
	})

	t.Run("REC-084 an entry written exactly at the cutoff stays", func(t *testing.T) {
		f := newRecordFixture(t)
		cutoff := daysAgo(400)
		f.appendAt(t, project, cutoff.Add(-time.Second))
		atCutoff := f.appendAt(t, project, cutoff)
		after := f.appendAt(t, project, cutoff.Add(time.Second))

		trim := f.trim(t, project, cutoff)

		assert.EqualValues(t, 1, trim.Deleted)
		entries := f.entries(t, project)
		require.Len(t, entries, 3)
		assert.Equal(t, atCutoff.ID, entries[0].ID)
		assert.Equal(t, after.ID, entries[1].ID)
	})

	t.Run("REC-091 a lowered setting trims at the next run and raising it restores nothing", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(600))
		f.appendAt(t, project, daysAgo(400))
		f.append(t, project, 1)
		job := record.NewRetention(f.queries, f.queries, 365)
		run := func(days int) int64 {
			require.NoError(t, f.queries.UpdateProjectSettings(f.ctx, projectScope(t, project),
				domain.ProjectSettingsPatch{RetentionRecordDays: &days}))
			removed, err := job.Run(f.ctx)
			require.NoError(t, err)
			return removed
		}

		assert.Zero(t, run(800))
		assert.EqualValues(t, 1, run(500))
		assert.EqualValues(t, 1, run(365))
		assert.Zero(t, run(800))

		f.requireValid(t, project, 3)
	})

	t.Run("REC-085 a project set to keep forever is not trimmed", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(400))
		forever := true
		require.NoError(t, f.queries.UpdateProjectSettings(f.ctx, projectScope(t, project),
			domain.ProjectSettingsPatch{RetentionRecordForever: &forever}))

		removed, err := record.NewRetention(f.queries, f.queries, 365).Run(f.ctx)

		require.NoError(t, err)
		assert.Zero(t, removed)
		assert.Equal(t, 1, f.count(t, entryCount, project))
	})

	t.Run("a soft-deleted project keeps its entries", func(t *testing.T) {
		f := newRecordFixture(t)
		f.appendAt(t, project, daysAgo(400))
		f.exec(t, `INSERT INTO projects (id, deleted_at) VALUES ($1, now())`, project)

		removed, err := record.NewRetention(f.queries, f.queries, 365).Run(f.ctx)

		require.NoError(t, err)
		assert.Zero(t, removed)
		assert.Equal(t, 1, f.count(t, entryCount, project))
	})

	t.Run("DB-027 each chain is trimmed in its own transaction", func(t *testing.T) {
		f := newRecordFixture(t)
		healthy := testutil.ID("record-retention-healthy")
		failing := testutil.ID("record-retention-failing")
		f.appendAt(t, healthy, daysAgo(400))
		f.appendAt(t, failing, daysAgo(400))
		f.exec(t, `CREATE FUNCTION record_test_refuse_one() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
		f.exec(t, fmt.Sprintf(`CREATE TRIGGER record_test_refuse_one BEFORE INSERT ON event_outbox
			FOR EACH ROW WHEN (NEW.project_id = '%s') EXECUTE FUNCTION record_test_refuse_one()`, failing))
		defer func() {
			f.exec(t, `DROP TRIGGER record_test_refuse_one ON event_outbox`)
			f.exec(t, `DROP FUNCTION record_test_refuse_one()`)
		}()

		removed, err := record.NewRetention(f.queries, f.queries, 365).Run(f.ctx)

		require.Error(t, err)
		assert.EqualValues(t, 1, removed)
		assert.Equal(t, 1, f.count(t, anchorCount, healthy))
		assert.Zero(t, f.count(t, anchorCount, failing))
		assert.Equal(t, 1, f.count(t, entryCount, failing))
	})

	t.Run("a legal hold stops the trim at the first held entry", func(t *testing.T) {
		f := newRecordFixture(t)
		for range 3 {
			f.appendAt(t, project, daysAgo(400))
		}
		f.exec(t, `INSERT INTO record_legal_holds (project_id, reason, from_seq) VALUES ($1, 'dispute', 2)`, project)

		assert.EqualValues(t, 1, f.trim(t, project, daysAgo(365)).Deleted)
		assert.True(t, f.verify(t, project).Valid)

		f.exec(t, `UPDATE record_legal_holds SET released_at = now() WHERE project_id = $1`, project)
		assert.EqualValues(t, 2, f.trim(t, project, daysAgo(365)).Deleted)
		assert.True(t, f.verify(t, project).Valid)
	})
}
