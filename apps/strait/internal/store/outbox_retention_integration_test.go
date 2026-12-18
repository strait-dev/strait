//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The relay prunes with these windows (events.TestRelayPruneWindows).
const (
	outboxDoneFor   = 24 * time.Hour
	outboxFailedFor = 14 * 24 * time.Hour
)

// outboxRow is one event of the outbox. The marks say what happened to it.
type outboxRow struct {
	at                          time.Time
	published, exported, failed bool
	failedAt                    time.Time
}

// addOutboxRow stores an event whose id and creation are of the time at, so it lands
// in the partition of that day, or in the default one when the day has none.
func addOutboxRow(t *testing.T, ctx context.Context, row outboxRow) string {
	t.Helper()
	mark := func(set bool) *time.Time {
		if !set {
			return nil
		}
		return &row.at
	}
	failedAt := mark(row.failed)
	if row.failed && !row.failedAt.IsZero() {
		failedAt = &row.failedAt
	}
	id := newID()
	stamp := domain.RetentionCutoffID(row.at).String()
	// The time of the id is the first 48 bits; the rest keeps it unique.
	id = stamp[:13] + id[13:]
	sweepExec(t, ctx, `
		INSERT INTO event_outbox (id, project_id, topic, aggregate_type, aggregate_id, payload, created_at, published_at, exported_at, failed_at)
		VALUES ($1, $2, 'run.state_changed', 'run', $1::uuid::text, '{}', $3, $4, $5, $6)`,
		id, testutil.ID("project-outbox-retention"), row.at, mark(row.published), mark(row.exported), failedAt)
	return id
}

func outboxHas(t *testing.T, ctx context.Context, id string) bool {
	t.Helper()
	return sweepCount(t, ctx, `SELECT count(*) FROM event_outbox WHERE id = $1`, id) == 1
}

// The days are years back, so a prune with a clock of that time reaches no partition of
// another test.
func TestOutboxRetention(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("outbox_retention_test")
	// Only the owner, or a role strait_grant_app_role gave it to, adds and drops a day
	// (TestGrantedAppRole). The test role has no such grant, so days go through the owner.
	ownerPool, err := testDB.TracedPool(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(ownerPool.Close)
	owner := store.New(ownerPool)
	pruner := q
	day := time.Date(2020, 5, 10, 0, 0, 0, 0, time.UTC)
	midnight := day.AddDate(0, 0, 1)

	setup := func(t *testing.T, days int) {
		t.Helper()
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM event_outbox`)
		pruner = q
		if days > 0 {
			pruner = owner
			require.NoError(t, owner.EnsureOutboxPartitions(ctx, system, day, days-1))
		}
		// Whatever a subtest leaves, its partitions go with it.
		t.Cleanup(func() {
			sweepExec(t, ctx, `DELETE FROM event_outbox`)
			_, err := owner.PruneOutbox(ctx, system, day.AddDate(0, 2, 0), day.AddDate(0, 2, 0))
			require.NoError(t, err)
		})
	}
	prune := func(t *testing.T, now time.Time) int {
		t.Helper()
		dropped, err := pruner.PruneOutbox(ctx, system, now.Add(-outboxDoneFor), now.Add(-outboxFailedFor))
		require.NoError(t, err)
		return dropped
	}

	t.Run("EVT-065 a finished row is kept until its day ended 24 hours ago", func(t *testing.T) {
		setup(t, 1)
		last := addOutboxRow(t, ctx, outboxRow{at: midnight.Add(-time.Second), published: true, exported: true})
		first := addOutboxRow(t, ctx, outboxRow{at: day, published: true, exported: true})

		assert.Zero(t, prune(t, midnight.Add(outboxDoneFor-time.Minute)))

		assert.True(t, outboxHas(t, ctx, last), "23 h 59 min old")
		assert.True(t, outboxHas(t, ctx, first), "the rows of a day go together")
	})

	t.Run("EVT-066 a day is dropped once it ended 24 hours ago and every row is done", func(t *testing.T) {
		setup(t, 2)
		old := addOutboxRow(t, ctx, outboxRow{at: midnight.Add(-time.Second), published: true, exported: true})
		next := addOutboxRow(t, ctx, outboxRow{at: midnight, published: true, exported: true})

		assert.Equal(t, 1, prune(t, midnight.Add(outboxDoneFor+time.Minute)))

		assert.False(t, outboxHas(t, ctx, old), "24 h 01 min old")
		assert.True(t, outboxHas(t, ctx, next), "the next day is not over for 24 hours")
	})

	t.Run("EVT-067 a row that is not exported, or not published, keeps its day until it is", func(t *testing.T) {
		for name, waiting := range map[string]outboxRow{
			"published, not exported": {published: true},
			"not published":           {},
		} {
			setup(t, 1)
			waiting.at = midnight.Add(-time.Hour)
			id := addOutboxRow(t, ctx, waiting)
			done := addOutboxRow(t, ctx, outboxRow{at: day, published: true, exported: true})

			assert.Zero(t, prune(t, midnight.Add(outboxDoneFor)), name)
			assert.Zero(t, prune(t, midnight.AddDate(0, 1, 0)), "%s, a month later", name)
			assert.True(t, outboxHas(t, ctx, id), name)
			assert.True(t, outboxHas(t, ctx, done), name)

			sweepExec(t, ctx, `UPDATE event_outbox SET published_at = now(), exported_at = now() WHERE id = $1`, id)
			assert.Equal(t, 1, prune(t, midnight.AddDate(0, 1, 0)), "%s, then exported", name)
			assert.False(t, outboxHas(t, ctx, id), name)
		}
	})

	t.Run("EVT-067 EVT-239 a row a sink is owed keeps its day, and for 14 days when it is given up on", func(t *testing.T) {
		for _, days := range []int{0, 1} {
			setup(t, days)
			id := addOutboxRow(t, ctx, outboxRow{at: day, published: true, exported: true})
			note := store.OwedSinkEvent{
				EventID: id, Sink: "webhook deliveries", ProjectID: testutil.ID("project-outbox-retention"),
				AggregateType: "run", AggregateID: id, Seq: 1, NextAttemptAt: day,
			}
			require.NoError(t, q.NoteOwedSinks(ctx, system, []store.OwedSinkEvent{note}, day))

			// The application role, outside any transaction, as the relay calls it.
			prune(t, midnight.AddDate(0, 1, 0))
			assert.True(t, outboxHas(t, ctx, id), "owed for a month")

			failedAt := midnight.AddDate(0, 1, 0)
			note.Failed = true
			require.NoError(t, q.SettleOwedSinkEvents(ctx, system, note.Sink, nil, []store.OwedSinkEvent{note}, failedAt))
			prune(t, failedAt.Add(outboxFailedFor-time.Minute))
			assert.True(t, outboxHas(t, ctx, id), "given up on for less than 14 days")

			prune(t, failedAt.Add(outboxFailedFor+time.Minute))
			assert.False(t, outboxHas(t, ctx, id))
			assert.Zero(t, sweepCount(t, ctx, `SELECT count(*) FROM event_sink_owed`))
		}
	})

	t.Run("EVT-068 a failed row is kept for 14 days after it failed", func(t *testing.T) {
		setup(t, 1)
		failedAt := midnight.Add(-time.Hour)
		id := addOutboxRow(t, ctx, outboxRow{at: day, failed: true, failedAt: failedAt})

		assert.Zero(t, prune(t, failedAt.Add(outboxFailedFor-time.Minute)))
		assert.True(t, outboxHas(t, ctx, id), "13 days, 23 h 59 min")

		assert.Equal(t, 1, prune(t, failedAt.Add(outboxFailedFor+time.Minute)))
		assert.False(t, outboxHas(t, ctx, id), "14 days and a minute")
	})

	t.Run("EVT-065 EVT-066 EVT-067 EVT-068 the default partition follows the same rules row by row", func(t *testing.T) {
		setup(t, 0)
		now := midnight
		keep := map[string]string{
			"done, 23 h 59 min old":     addOutboxRow(t, ctx, outboxRow{at: now.Add(-outboxDoneFor + time.Minute), published: true, exported: true}),
			"published, not exported":   addOutboxRow(t, ctx, outboxRow{at: now.AddDate(0, -1, 0), published: true}),
			"not published":             addOutboxRow(t, ctx, outboxRow{at: now.AddDate(0, -1, 0)}),
			"failed a minute too young": addOutboxRow(t, ctx, outboxRow{at: now.AddDate(0, -1, 0), failed: true, failedAt: now.Add(-outboxFailedFor + time.Minute)}),
		}
		gone := map[string]string{
			"done, 24 h 01 min old": addOutboxRow(t, ctx, outboxRow{at: now.Add(-outboxDoneFor - time.Minute), published: true, exported: true}),
			"failed long enough":    addOutboxRow(t, ctx, outboxRow{at: now.AddDate(0, -1, 0), failed: true, failedAt: now.Add(-outboxFailedFor - time.Minute)}),
		}
		require.Equal(t, len(keep)+len(gone), sweepCount(t, ctx, `SELECT count(*) FROM event_outbox_default`))

		assert.Zero(t, prune(t, now))

		for name, id := range keep {
			assert.True(t, outboxHas(t, ctx, id), name)
		}
		for name, id := range gone {
			assert.False(t, outboxHas(t, ctx, id), name)
		}
	})

	t.Run("EVT-066 the default partition is emptied a batch at a time", func(t *testing.T) {
		setup(t, 0)
		for range 5 {
			addOutboxRow(t, ctx, outboxRow{at: day, published: true, exported: true})
		}
		kept := addOutboxRow(t, ctx, outboxRow{at: day, published: true})

		require.NoError(t, store.PruneDefaultOutboxForTest(ctx, q, midnight, midnight, 2))

		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM event_outbox`))
		assert.True(t, outboxHas(t, ctx, kept))
	})
}

func TestOutboxBacklogReportsTheExportLag(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	sweepExec(t, ctx, `DELETE FROM event_outbox`)
	t.Cleanup(func() { sweepExec(t, ctx, `DELETE FROM event_outbox`) })
	age := func() time.Duration {
		backlog, err := q.ReadOutboxBacklog(ctx, store.NewSystemScope("outbox_retention_test"))
		require.NoError(t, err)
		return backlog.OldestUnexportedAge
	}
	now := time.Now()

	addOutboxRow(t, ctx, outboxRow{at: now.Add(-9 * time.Hour), published: true, exported: true})
	addOutboxRow(t, ctx, outboxRow{at: now.Add(-9 * time.Hour), failed: true})
	addOutboxRow(t, ctx, outboxRow{at: now.Add(-9 * time.Hour)})
	assert.Zero(t, age(), "DUR-071 an event that is exported, failed or not published does not wait for the export")

	oldest := addOutboxRow(t, ctx, outboxRow{at: now.Add(-7 * time.Hour), published: true})
	addOutboxRow(t, ctx, outboxRow{at: now.Add(-time.Hour), published: true})
	assert.InDelta(t, (7 * time.Hour).Seconds(), age().Seconds(), 60, "DUR-071 the age is that of the oldest")

	sweepExec(t, ctx, `UPDATE event_outbox SET exported_at = now() WHERE id = $1`, oldest)
	assert.InDelta(t, time.Hour.Seconds(), age().Seconds(), 60, "DUR-071 it falls as the export catches up")
}
