//go:build integration

package record_test

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
)

// appended returns the seq ranges the outbox events of a chain name, oldest first.
func (f recordFixture) appended(t *testing.T, project string) [][2]int64 {
	t.Helper()
	rows, err := recordDB.Pool.Query(f.ctx,
		`SELECT payload FROM event_outbox WHERE topic = $1 AND project_id = $2 ORDER BY seq`,
		store.RecordAppendedTopic, project)
	require.NoError(t, err)
	defer rows.Close()
	var ranges [][2]int64
	for rows.Next() {
		var payload []byte
		require.NoError(t, rows.Scan(&payload))
		var event store.RecordAppended
		require.NoError(t, json.Unmarshal(payload, &event))
		first, last, ok := event.Range()
		require.True(t, ok, string(payload))
		ranges = append(ranges, [2]int64{first, last})
	}
	require.NoError(t, rows.Err())
	return ranges
}

// batchFor returns one entry per project given, numbered by position.
func batchFor(projects ...string) []*domain.AuditEvent {
	entries := make([]*domain.AuditEvent, len(projects))
	for i, project := range projects {
		entries[i] = newEntry(i)
		entries[i].ProjectID = project
	}
	return entries
}

func TestAppendBatch(t *testing.T) {
	a, b := testutil.ID("record-batch-a"), testutil.ID("record-batch-b")

	t.Run("REC-001 a batch extends each chain in the order given and names it once", func(t *testing.T) {
		f := newRecordFixture(t)
		head := f.append(t, a, 1)[0]
		entries := batchFor(a, b, a, b, a)

		require.NoError(t, record.Append(f.ctx, f.queries, entries...))

		assert.Equal(t, head.EntryHash, entries[0].PreviousHash)
		assert.Equal(t, []int64{2, 1, 3, 2, 4},
			[]int64{entries[0].Seq, entries[1].Seq, entries[2].Seq, entries[3].Seq, entries[4].Seq})
		assert.Equal(t, entries[0].EntryHash, entries[2].PreviousHash)
		assert.Equal(t, entries[2].EntryHash, entries[4].PreviousHash)
		assert.Equal(t, store.ZeroHash, entries[1].PreviousHash)
		f.requireValid(t, a, 4)
		f.requireValid(t, b, 2)
		assert.Equal(t, [][2]int64{{1, 1}, {2, 4}}, f.appended(t, a))
		assert.Equal(t, [][2]int64{{1, 2}}, f.appended(t, b))
	})

	t.Run("each entry of a batch has its own time, in chain order", func(t *testing.T) {
		f := newRecordFixture(t)
		entries := batchFor(slices.Repeat([]string{a}, 50)...)

		require.NoError(t, record.Append(f.ctx, f.queries, entries...))

		for i := 1; i < len(entries); i++ {
			require.True(t, entries[i].CreatedAt.After(entries[i-1].CreatedAt), "entry %d", i)
		}
	})

	t.Run("REC-006 a batch with an entry that cannot be stored appends none", func(t *testing.T) {
		f := newRecordFixture(t)
		taken := f.append(t, b, 1)[0]
		entries := batchFor(a, a, b)
		entries[2].ID = taken.ID

		require.ErrorIs(t, record.Append(f.ctx, f.queries, entries...), record.ErrEntryExists)

		assert.Zero(t, entries[0].Seq, "the entries are left as they were")
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_entries`))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = $1`, store.RecordAppendedTopic))
		require.NoError(t, record.Append(f.ctx, f.queries, batchFor(a, b)...))
		f.requireValid(t, a, 1)
		f.requireValid(t, b, 2)
	})

	t.Run("an entry id that is already in the Record is reported as such", func(t *testing.T) {
		f := newRecordFixture(t)
		taken := f.append(t, a, 1)[0]
		again := batchFor(a)[0]
		again.ID = taken.ID

		require.ErrorIs(t, record.Append(f.ctx, f.queries, again), record.ErrEntryExists)

		f.requireValid(t, a, 1)
	})

	t.Run("REC-006 a batch whose transaction rolls back leaves no gap", func(t *testing.T) {
		f := newRecordFixture(t)
		abort := errors.New("the change failed")

		err := f.queries.WithTxQueries(f.ctx, func(tx *store.Queries) error {
			if err := record.Append(f.ctx, tx, batchFor(a, a, a)...); err != nil {
				return err
			}
			return abort
		})
		require.ErrorIs(t, err, abort)

		assert.Empty(t, f.appended(t, a))
		next := f.append(t, a, 1)[0]
		assert.EqualValues(t, 1, next.Seq)
		f.requireValid(t, a, 1)
	})

	t.Run("REC-005 batches that share chains in any order give dense chains", func(t *testing.T) {
		f := newRecordFixture(t)
		const writers, rounds = 8, 10
		appends := pool.New().WithErrors()
		for w := range writers {
			order := []string{a, b}
			if w%2 == 1 {
				order = []string{b, a}
			}
			appends.Go(func() error {
				for range rounds {
					if err := record.Append(f.ctx, f.queries, batchFor(order...)...); err != nil {
						return err
					}
				}
				return nil
			})
		}
		require.NoError(t, appends.Wait(), "heads are locked in one order, so no batch deadlocks another")

		for _, project := range []string{a, b} {
			f.requireValid(t, project, writers*rounds)
			for i, entry := range f.entries(t, project) {
				require.EqualValues(t, i+1, entry.Seq)
			}
		}
	})

	t.Run("an empty batch appends nothing", func(t *testing.T) {
		f := newRecordFixture(t)
		require.NoError(t, record.Append(f.ctx, f.queries))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM record_entries`))
	})
}
