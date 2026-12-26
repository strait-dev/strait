//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

var logDrainTestScope = store.NewSystemScope("log-drain-test")

type logDrainFixture struct {
	q     *store.Queries
	drain *domain.LogDrain
	job   *domain.Job
}

func newLogDrainFixture(t *testing.T, ctx context.Context) logDrainFixture {
	t.Helper()
	q := mustStore(t)
	projectID := newID()
	job := mustCreateJob(t, ctx, q, projectID)
	return logDrainFixture{q: q, job: job, drain: mustCreateEnabledDrain(t, ctx, q, projectID)}
}

func mustCreateEnabledDrain(t *testing.T, ctx context.Context, q *store.Queries, projectID string) *domain.LogDrain {
	t.Helper()
	drain := &domain.LogDrain{
		ID: newID(), ProjectID: projectID, Name: "drain-" + newID(), DrainType: "http",
		EndpointURL: "https://logs.example.com/ingest", AuthType: "bearer",
		AuthConfig: map[string]string{"token": "drain-token"}, Enabled: true,
	}
	require.NoError(t, q.CreateLogDrain(ctx, drain))
	return drain
}

// feedRun creates a run with the given number of events and puts it in the
// project's feed, as the event relay does.
func (f logDrainFixture) feedRun(t *testing.T, ctx context.Context, events int) *domain.JobRun {
	t.Helper()
	run := mustCreateRun(t, ctx, f.q, f.job)
	for range events {
		require.NoError(t, f.q.InsertEvent(ctx, &domain.RunEvent{RunID: run.ID, Type: "log", Level: "info", Message: "line"}))
	}
	require.NoError(t, f.q.CreateOutboxLogDrainRuns(ctx, logDrainTestScope, []store.OutboxLogDrainRun{
		{ProjectID: run.ProjectID, RunID: run.ID},
	}))
	return run
}

func (f logDrainFixture) claim(t *testing.T, ctx context.Context, batchRuns int) []domain.LogDrainClaim {
	t.Helper()
	claims, err := f.q.ClaimLogDrains(ctx, logDrainTestScope, 10, batchRuns, time.Minute, logDrainTestRetention)
	require.NoError(t, err)
	return claims
}

func (f logDrainFixture) batch(t *testing.T, ctx context.Context, claim domain.LogDrainClaim) []domain.LogDrainEvent {
	t.Helper()
	events, err := f.q.ListLogDrainBatch(ctx, logDrainTestScope, claim, 1000)
	require.NoError(t, err)
	return events
}

func runIDsOf(events []domain.LogDrainEvent) []string {
	return lo.Uniq(lo.Map(events, func(e domain.LogDrainEvent, _ int) string { return e.Event.RunID }))
}

func TestLogDrainCursor(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-195 a claim batches runs in feed order and an advance passes them once", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		first, second, third := f.feedRun(t, ctx, 2), f.feedRun(t, ctx, 1), f.feedRun(t, ctx, 1)

		claims := f.claim(t, ctx, 2)
		require.Len(t, claims, 1)
		claim := claims[0]
		assert.Equal(t, f.drain.ID, claim.Drain.ID)
		assert.Equal(t, map[string]string{"token": "drain-token"}, claim.Drain.AuthConfig)
		assert.Equal(t, []string{first.ID, second.ID}, runIDsOf(f.batch(t, ctx, claim)))

		held, err := f.q.AdvanceLogDrain(ctx, claim, claim.UpTo, 0, domain.LogDrainAnswer{})
		require.NoError(t, err)
		assert.True(t, held)

		next := f.claim(t, ctx, 2)
		require.Len(t, next, 1)
		assert.Equal(t, []string{third.ID}, runIDsOf(f.batch(t, ctx, next[0])))
		_, err = f.q.AdvanceLogDrain(ctx, next[0], next[0].UpTo, 0, domain.LogDrainAnswer{})
		require.NoError(t, err)
		assert.Empty(t, f.claim(t, ctx, 2), "a passed run is claimed again")
	})

	t.Run("EVT-199 one lease per drain and an expired lease sends the same batch", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)

		stale := f.claim(t, ctx, 10)
		require.Len(t, stale, 1)
		f.feedRun(t, ctx, 1)
		assert.Empty(t, f.claim(t, ctx, 10), "a leased drain is claimed again")

		_, err := testDB.Pool.Exec(ctx, `UPDATE log_drain_cursors SET lease_until = now() - interval '1 second'`)
		require.NoError(t, err)
		taken := f.claim(t, ctx, 10)
		require.Len(t, taken, 1)
		assert.Equal(t, stale[0].UpTo, taken[0].UpTo, "the repeat is not the same batch")

		held, err := f.q.AdvanceLogDrain(ctx, stale[0], stale[0].UpTo, 0, domain.LogDrainAnswer{})
		require.NoError(t, err)
		assert.False(t, held, "a node that lost its lease moved the cursor")
		held, err = f.q.DeferLogDrain(ctx, stale[0], domain.LogDrainRetry{UpTo: stale[0].UpTo, Failures: 9})
		require.NoError(t, err)
		assert.False(t, held)
		held, err = f.q.PinLogDrainBatch(ctx, stale[0], 0)
		require.NoError(t, err)
		assert.False(t, held)
	})

	t.Run("EVT-196 a deferred drain waits for its delay and keeps its pinned batch", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		first := f.feedRun(t, ctx, 1)
		f.feedRun(t, ctx, 1)

		claim := f.claim(t, ctx, 10)[0]
		narrowed := f.batch(t, ctx, claim)[0].Seq
		held, err := f.q.DeferLogDrain(ctx, claim, domain.LogDrainRetry{UpTo: narrowed, Failures: 1, Delay: time.Hour})
		require.NoError(t, err)
		require.True(t, held)
		assert.Empty(t, f.claim(t, ctx, 10))

		_, err = testDB.Pool.Exec(ctx, `UPDATE log_drain_cursors SET next_attempt_at = now()`)
		require.NoError(t, err)
		again := f.claim(t, ctx, 10)
		require.Len(t, again, 1)
		assert.Equal(t, 1, again[0].Failures)
		assert.Equal(t, narrowed, again[0].UpTo)
		assert.Equal(t, []string{first.ID}, runIDsOf(f.batch(t, ctx, again[0])))
	})

	t.Run("EVT-194 a disabled drain is not claimed and a new drain starts at its creation", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		old := f.feedRun(t, ctx, 1)
		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": false}))
		assert.Empty(t, f.claim(t, ctx, 10))

		later := mustCreateEnabledDrain(t, ctx, f.q, f.drain.ProjectID)
		assert.Empty(t, f.claim(t, ctx, 10), "a drain received a run fed before it existed")
		fresh := f.feedRun(t, ctx, 1)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, later.ID, claims[0].Drain.ID)
		assert.Equal(t, []string{fresh.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
		assert.NotContains(t, runIDsOf(f.batch(t, ctx, claims[0])), old.ID)
	})

	t.Run("EVT-038 a batch holds only the drain's project", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		other := newLogDrainFixture(t, ctx)
		mine := f.feedRun(t, ctx, 1)
		theirs := other.feedRun(t, ctx, 1)
		// A feed row that names another project's run yields nothing.
		require.NoError(t, f.q.CreateOutboxLogDrainRuns(ctx, logDrainTestScope, []store.OutboxLogDrainRun{
			{ProjectID: f.drain.ProjectID, RunID: theirs.ID},
		}))

		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 2)
		byDrain := lo.KeyBy(claims, func(c domain.LogDrainClaim) string { return c.Drain.ID })
		assert.Equal(t, []string{mine.ID}, runIDsOf(f.batch(t, ctx, byDrain[f.drain.ID])))
		assert.Equal(t, []string{theirs.ID}, runIDsOf(f.batch(t, ctx, byDrain[other.drain.ID])))
	})

	t.Run("EVT-199 nodes claiming at once never share a drain", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		for range 4 {
			mustCreateEnabledDrain(t, ctx, f.q, f.drain.ProjectID)
		}
		f.feedRun(t, ctx, 1)

		results := make([][]domain.LogDrainClaim, 8)
		wg := tasks.New(t)
		for node := range results {
			wg.Go(func() {
				claims, err := f.q.ClaimLogDrains(ctx, logDrainTestScope, 10, 10, time.Minute, logDrainTestRetention)
				assert.NoError(t, err)
				results[node] = claims
			})
		}
		wg.Wait()

		claimed := lo.Map(lo.Flatten(results), func(c domain.LogDrainClaim, _ int) string { return c.Drain.ID })
		assert.Len(t, claimed, 5)
		assert.Len(t, lo.Uniq(claimed), 5, "a drain was claimed twice")
	})

	t.Run("EVT-199 the sweep keeps what a drain still needs and reports what expired", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		claim := f.claim(t, ctx, 10)[0]
		f.feedRun(t, ctx, 1)

		sweep, err := f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Zero(t, sweep.Passed+sweep.Expired, "a row was removed before its drain passed it")

		_, err = f.q.AdvanceLogDrain(ctx, claim, claim.UpTo, 0, domain.LogDrainAnswer{})
		require.NoError(t, err)
		sweep, err = f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), sweep.Passed)
		assert.Zero(t, sweep.Expired)

		// Runs of a project whose drains are gone go with retention, and no
		// drain missed them.
		orphan := newLogDrainFixture(t, ctx)
		orphan.feedRun(t, ctx, 1)
		require.NoError(t, f.q.DeleteLogDrain(ctx, orphan.drain.ID, orphan.drain.ProjectID))

		_, err = testDB.Pool.Exec(ctx, `UPDATE log_drain_feed SET created_at = now() - interval '2 hours'`)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE log_drains SET created_at = now() - interval '3 hours'`)
		require.NoError(t, err)
		sweep, err = f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Zero(t, sweep.Passed+sweep.Expired, "a drain that is on lost a run to its age")
		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": false}))
		sweep, err = f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), sweep.Passed)
		assert.Equal(t, int64(1), sweep.Expired, "only a run a drain still needed counts as expired")
		var left int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM log_drain_feed`).Scan(&left))
		assert.Zero(t, left)
	})

	t.Run("EVT-038 a drain with unreadable credentials stalls no other drain", func(t *testing.T) {
		mustClean(t, ctx)
		broken := newLogDrainFixture(t, ctx)
		healthy := newLogDrainFixture(t, ctx)
		broken.feedRun(t, ctx, 1)
		healthy.feedRun(t, ctx, 1)
		_, err := testDB.Pool.Exec(ctx, `UPDATE log_drains SET auth_config = '{"token": 5}' WHERE id = $1`, broken.drain.ID)
		require.NoError(t, err)

		claims, err := healthy.q.ClaimLogDrains(ctx, logDrainTestScope, 10, 10, time.Minute, logDrainTestRetention)
		require.ErrorContains(t, err, broken.drain.ID)
		require.Len(t, claims, 1)
		assert.Equal(t, healthy.drain.ID, claims[0].Drain.ID)
	})

	t.Run("EVT-194 a drain disabled while runs were fed gets them when enabled again", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": false}))
		run := f.feedRun(t, ctx, 1)
		assert.Empty(t, f.claim(t, ctx, 10))

		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": true}))
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
	})

	t.Run("EVT-199 a claim waits for the relay's feed and then takes the drain", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		run := mustCreateRun(t, ctx, f.q, f.job)

		relay, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = relay.Rollback(ctx) }()
		require.NoError(t, store.New(relay).CreateOutboxLogDrainRuns(ctx, logDrainTestScope, []store.OutboxLogDrainRun{
			{ProjectID: run.ProjectID, RunID: run.ID},
		}))

		var (
			wg      = tasks.New(t)
			claimed []domain.LogDrainClaim
		)
		wg.Go(func() {
			var err error
			claimed, err = f.q.ClaimLogDrains(ctx, logDrainTestScope, 10, 10, time.Minute, logDrainTestRetention)
			assert.NoError(t, err)
		})
		require.Eventually(t, func() bool {
			var waiting int
			err := testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
			return err == nil && waiting > 0
		}, 10*time.Second, 10*time.Millisecond, "the claim did not wait for the relay")
		require.NoError(t, relay.Commit(ctx))
		wg.Wait()

		require.Len(t, claimed, 1)
		assert.Equal(t, f.drain.ID, claimed[0].Drain.ID)
	})

	t.Run("EVT-199 a drain whose runs expired is not read again until it is fed", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		expireLogDrainFeed(t, ctx)
		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": false}))

		sweep, err := f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), sweep.Expired)
		assert.Zero(t, sweep.Behind, "a drain with nothing left is still listed")
		assert.Zero(t, listedLogDrains(t, ctx))

		require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": true}))
		run := f.feedRun(t, ctx, 1)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
		sweep, err = f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), sweep.Behind)
	})

	t.Run("EVT-199 a run fed while the sweep runs stays listed", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM log_drain_feed`)
		require.NoError(t, err)
		run := mustCreateRun(t, ctx, f.q, f.job)
		require.NoError(t, f.q.InsertEvent(ctx, &domain.RunEvent{RunID: run.ID, Type: "log", Level: "info", Message: "line"}))

		relay, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = relay.Rollback(ctx) }()
		require.NoError(t, store.New(relay).CreateOutboxLogDrainRuns(ctx, logDrainTestScope, []store.OutboxLogDrainRun{
			{ProjectID: run.ProjectID, RunID: run.ID},
		}))

		// The sweep reads the cursor before the feed commits and writes after it.
		wg := tasks.New(t)
		wg.Go(func() {
			_, err := f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
			assert.NoError(t, err)
		})
		require.Eventually(t, func() bool {
			var waiting int
			err := testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
			return err == nil && waiting > 0
		}, 10*time.Second, 10*time.Millisecond)
		require.NoError(t, relay.Commit(ctx))
		wg.Wait()

		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1, "the sweep unlisted a drain that had just been fed")
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
	})

	t.Run("EVT-199 a run fed past a drain the relay did not see is listed by the next sweep", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		run := f.feedRun(t, ctx, 1)
		// The drain was created while the relay pass ran: the pass wrote no mark for it.
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM log_drain_cursors`)
		require.NoError(t, err)
		assert.Empty(t, f.claim(t, ctx, 10))

		sweep, err := f.q.SweepLogDrainFeed(ctx, logDrainTestScope, time.Hour, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(1), sweep.Behind)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
	})

	t.Run("EVT-198 runs a drain gives up on are named in the project's audit record", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		run := f.feedRun(t, ctx, 1)
		claim := f.claim(t, ctx, 10)[0]

		require.NoError(t, f.q.RecordLogDrainDead(ctx, logDrainTestScope, claim, domain.LogDrainDead{
			RunIDs: []string{run.ID}, Reason: domain.LogDrainDeadServerError, StatusCode: 500, Events: 1,
		}))

		entries, err := f.q.ListAuditEventsScoped(ctx, scopedProject(f.drain.ProjectID), "", "log_drain", f.drain.ID, 10, nil, nil, nil, true)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		assert.Equal(t, domain.AuditActionLogDrainRunsDropped, entries[0].Action)
		assert.Equal(t, "system", entries[0].ActorType)
		var details map[string]any
		require.NoError(t, json.Unmarshal(entries[0].Details, &details))
		assert.Equal(t, map[string]any{
			"run_count": float64(1), "run_ids": []any{run.ID}, "reason": domain.LogDrainDeadServerError,
			"status_code": float64(500), "event_count": float64(1), "drain_name": f.drain.Name,
		}, details)
		assert.NotContains(t, string(entries[0].Details), "drain-token", "the entry carries a credential")
	})

	t.Run("EVT-198 an audit entry names at most 100 runs and counts them all", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		claim := f.claim(t, ctx, 10)[0]
		runs := make([]string, 250)
		for i := range runs {
			runs[i] = newID()
		}

		require.NoError(t, f.q.RecordLogDrainDead(ctx, logDrainTestScope, claim, domain.LogDrainDead{
			RunIDs: runs, Reason: domain.LogDrainDeadRefused, StatusCode: 400, Events: 250,
		}))

		entries, err := f.q.ListAuditEventsScoped(ctx, scopedProject(f.drain.ProjectID), "", "log_drain", f.drain.ID, 10, nil, nil, nil, true)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		var details struct {
			RunCount int      `json:"run_count"`
			RunIDs   []string `json:"run_ids"`
		}
		require.NoError(t, json.Unmarshal(entries[0].Details, &details))
		assert.Equal(t, 250, details.RunCount)
		assert.Equal(t, runs[:100], details.RunIDs)
	})

	t.Run("EVT-189 the cross-project statements need a system scope", func(t *testing.T) {
		q := mustStore(t)
		_, err := q.ClaimLogDrains(ctx, store.SystemScope{}, 1, 1, time.Minute, logDrainTestRetention)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.SweepLogDrainFeed(ctx, store.SystemScope{}, time.Hour, 1)
		require.ErrorIs(t, err, store.ErrMissingScope)
		err = q.CreateOutboxLogDrainRuns(ctx, store.SystemScope{}, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
		err = q.RecordLogDrainDead(ctx, store.SystemScope{}, domain.LogDrainClaim{}, domain.LogDrainDead{})
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}

// The claim reads the head of each drain's feed, not the whole feed once per
// drain, while the statistics still say that the feed is empty.
func TestClaimLogDrains_ReadsHeadsWithStaleStatistics(t *testing.T) {
	const drains, perDrain = 100, 100
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	exec(`ALTER TABLE log_drain_feed SET (autovacuum_enabled = false)`)
	t.Cleanup(func() { exec(`ALTER TABLE log_drain_feed RESET (autovacuum_enabled)`) })
	exec(`ANALYZE log_drain_feed`)
	for range drains {
		projectID := newID()
		mustCreateJob(t, ctx, q, projectID)
		mustCreateEnabledDrain(t, ctx, q, projectID)
	}
	exec(`INSERT INTO log_drain_feed (project_id, run_id)
		SELECT d.project_id, uuidv7() FROM generate_series(1, $1::int), log_drains d`, perDrain)
	// Nine drains in ten have caught up.
	exec(`INSERT INTO log_drain_cursors (project_id, drain_id, fed_seq, last_seq)
		SELECT d.project_id, d.id, h.head, CASE WHEN d.n % 10 = 0 THEN 0 ELSE h.head END
		FROM (SELECT project_id, id, row_number() OVER (ORDER BY id) AS n FROM log_drains) d
		CROSS JOIN LATERAL (SELECT max(seq) AS head FROM log_drain_feed f WHERE f.project_id = d.project_id) h`)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	rowsRead := func() (n int) {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, `SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0)
			FROM pg_stat_xact_user_tables WHERE relname = 'log_drain_feed'`).Scan(&n))
		return n
	}

	before := rowsRead()
	claims, err := store.New(tx).ClaimLogDrains(ctx, logDrainTestScope, 10, 20, time.Minute, logDrainTestRetention)
	require.NoError(t, err)

	assert.Len(t, claims, 10, "EVT-195")
	assert.Less(t, rowsRead()-before, drains*perDrain, "EVT-195 feed rows read by one claim")
}

// expireLogDrainFeed ages every drain and fed run past a retention of an hour.
func expireLogDrainFeed(t *testing.T, ctx context.Context) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `UPDATE log_drains SET created_at = now() - interval '3 hours'`)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `UPDATE log_drain_feed SET created_at = now() - interval '2 hours'`)
	require.NoError(t, err)
}

// listedLogDrains counts the drains a claim reads.
func listedLogDrains(t *testing.T, ctx context.Context) (n int) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM log_drain_cursors WHERE fed_seq > last_seq`).Scan(&n))
	return n
}

// A claim reads the drains with something to send, not every enabled drain.
func TestClaimLogDrains_ReadsOnlyDrainsBehindTheirFeed(t *testing.T) {
	const drains, behind = 500, 3
	ctx := context.Background()
	mustClean(t, ctx)
	seedLogDrains(t, ctx, drains, behind)
	// The seed's updates leave dead index entries, which autovacuum removes on a
	// live system. The statistics stay as the seed left them.
	_, err := testDB.Pool.Exec(ctx, `VACUUM log_drain_cursors`)
	require.NoError(t, err)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	tables := []string{"log_drains", "log_drain_cursors", "log_drain_feed"}
	before := rowsReturned(t, ctx, tx, tables...)
	claims, err := store.New(tx).ClaimLogDrains(ctx, logDrainTestScope, 10, 20, time.Minute, logDrainTestRetention)
	require.NoError(t, err)

	assert.Len(t, claims, behind, "EVT-195")
	assert.Less(t, rowsReturned(t, ctx, tx, tables...)-before, int64(drains), "EVT-195 rows read by one claim")
}
