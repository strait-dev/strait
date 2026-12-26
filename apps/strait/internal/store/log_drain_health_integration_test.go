//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const logDrainTestRetention = 7 * 24 * time.Hour

var (
	drainAccepted = domain.LogDrainAnswer{Verdict: domain.LogDrainAccepted}
	drainFailed   = domain.LogDrainAnswer{Verdict: domain.LogDrainFailed, Error: "the endpoint answered 503"}
)

func (f logDrainFixture) read(t *testing.T, ctx context.Context) *domain.LogDrain {
	t.Helper()
	drain, err := f.q.GetLogDrainScoped(ctx, scopedProject(f.drain.ProjectID), f.drain.ID)
	require.NoError(t, err)
	return drain
}

func (f logDrainFixture) enable(t *testing.T, ctx context.Context, on bool) {
	t.Helper()
	require.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": on}))
}

// moveTime makes everything the drain and its feed remember older.
func (f logDrainFixture) moveTime(t *testing.T, ctx context.Context, by time.Duration) {
	t.Helper()
	for _, sql := range []string{
		`UPDATE log_drains SET created_at = created_at - $2::interval WHERE project_id = $1`,
		`UPDATE log_drain_feed SET created_at = created_at - $2::interval WHERE project_id = $1`,
		`UPDATE log_drain_cursors SET failing_since = failing_since - $2::interval, working_since = working_since - $2::interval,
			last_attempt_at = last_attempt_at - $2::interval, next_attempt_at = next_attempt_at - $2::interval,
			lease_until = lease_until - $2::interval, last_error_at = last_error_at - $2::interval,
			stopped_at = stopped_at - $2::interval WHERE project_id = $1`,
	} {
		_, err := testDB.Pool.Exec(ctx, sql, f.drain.ProjectID, by)
		require.NoError(t, err)
	}
}

// due ends the backoff now, so the next claim finds that the drain waited for nothing.
func (f logDrainFixture) due(t *testing.T, ctx context.Context) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `UPDATE log_drain_cursors SET next_attempt_at = now() WHERE drain_id = $1`, f.drain.ID)
	require.NoError(t, err)
}

// work has the drain accept a batch, and answer ages ago by the given time.
func (f logDrainFixture) workedFor(t *testing.T, ctx context.Context, age time.Duration) {
	t.Helper()
	f.feedRun(t, ctx, 1)
	claim := f.claim(t, ctx, 10)[0]
	_, err := f.q.AdvanceLogDrain(ctx, claim, claim.UpTo, 0, drainAccepted)
	require.NoError(t, err)
	f.moveTime(t, ctx, age)
}

func (f logDrainFixture) fail(t *testing.T, ctx context.Context) {
	t.Helper()
	f.due(t, ctx)
	claim := f.claim(t, ctx, 10)[0]
	_, err := f.q.DeferLogDrain(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Failures: claim.Failures + 1, Answer: drainFailed})
	require.NoError(t, err)
}

func (f logDrainFixture) entries(t *testing.T, ctx context.Context) []map[string]any {
	t.Helper()
	entries, err := f.q.ListAuditEventsScoped(ctx, scopedProject(f.drain.ProjectID), "", "log_drain", f.drain.ID, 10, nil, nil, nil, true)
	require.NoError(t, err)
	out := make([]map[string]any, len(entries))
	for i := range entries {
		require.NoError(t, json.Unmarshal(entries[i].Details, &out[i]))
		out[i]["action"] = entries[i].Action
	}
	return out
}

func (f logDrainFixture) sweep(t *testing.T, ctx context.Context) domain.LogDrainSweep {
	t.Helper()
	sweep, err := f.q.SweepLogDrainFeed(ctx, logDrainTestScope, logDrainTestRetention, 100)
	require.NoError(t, err)
	return sweep
}

func (f logDrainFixture) feedLeft(t *testing.T, ctx context.Context) (n int) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM log_drain_feed WHERE project_id = $1`, f.drain.ProjectID).Scan(&n))
	return n
}

func TestLogDrainHealth(t *testing.T) {
	ctx := context.Background()
	const day = 24 * time.Hour

	t.Run("EVT-197 the drain shows that it fails, its last error and when it stops", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		assert.Equal(t, domain.LogDrainActive, f.read(t, ctx).State)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)

		drain := f.read(t, ctx)
		assert.Equal(t, domain.LogDrainFailing, drain.State)
		assert.Equal(t, "the endpoint answered 503", drain.LastError)
		require.NotNil(t, drain.FailingSince)
		require.NotNil(t, drain.StopsAt)
		assert.Equal(t, 7*day, drain.StopsAt.Sub(*drain.FailingSince))
		assert.WithinDuration(t, time.Now(), *drain.LastErrorAt, time.Minute)
		listed, err := f.q.ListLogDrainsScoped(ctx, scopedProject(f.drain.ProjectID))
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, domain.LogDrainFailing, listed[0].State)

		// More failures keep the start; a refusal of the content ends nothing; a success does.
		since := *drain.FailingSince
		claim := f.claim(t, ctx, 10)[0]
		_, err = f.q.DeferLogDrain(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Answer: domain.LogDrainAnswer{
			Verdict: domain.LogDrainRefusedContent, Error: "the endpoint answered 400",
		}})
		require.NoError(t, err)
		drain = f.read(t, ctx)
		require.NotNil(t, drain.FailingSince)
		assert.WithinDuration(t, since, *drain.FailingSince, 5*time.Second)
		assert.Equal(t, "the endpoint answered 400", drain.LastError)
		claim = f.claim(t, ctx, 10)[0]
		_, err = f.q.AdvanceLogDrain(ctx, claim, claim.UpTo, 0, drainAccepted)
		require.NoError(t, err)
		drain = f.read(t, ctx)
		assert.Equal(t, domain.LogDrainActive, drain.State)
		assert.Nil(t, drain.FailingSince)
		assert.Nil(t, drain.StopsAt)
		assert.Equal(t, "the endpoint answered 400", drain.LastError, "the last error is history")
	})

	t.Run("EVT-197 the claim counts the time of failing without the time the drain waited for Strait", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.moveTime(t, ctx, 3*day)
		f.due(t, ctx)
		claim := f.claim(t, ctx, 10)[0]
		assert.InDelta(t, (3 * day).Hours(), claim.FailingFor.Hours(), 0.1, "a backoff is time of failing")
		_, err := f.q.DeferLogDrain(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Answer: drainFailed})
		require.NoError(t, err)

		// Nothing claims for 10 days: the deliveries were paused, or no worker ran.
		f.moveTime(t, ctx, 10*day)
		claim = f.claim(t, ctx, 10)[0]
		assert.InDelta(t, (3 * day).Hours(), claim.FailingFor.Hours(), 0.1, "the pause counted as failing")
	})

	t.Run("EVT-134 nothing is claimed while deliveries are paused, and that time is not failing", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.due(t, ctx)
		_, err := f.q.PauseDeliveries(ctx, "operator", "incident")
		require.NoError(t, err)
		assert.Empty(t, f.claim(t, ctx, 10))

		f.moveTime(t, ctx, 8*day)
		_, err = f.q.ResumeDeliveries(ctx)
		require.NoError(t, err)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Less(t, claims[0].FailingFor, time.Hour, "the pause would turn the drain off")
		assert.False(t, claims[0].Overdue, "the pause would drop the runs that waited")
	})

	t.Run("EVT-197 a stop turns the drain off, keeps its batch and says so, all or nothing", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		run := f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.moveTime(t, ctx, 7*day)
		f.due(t, ctx)
		claim := f.claim(t, ctx, 10)[0]
		require.GreaterOrEqual(t, claim.FailingFor, 7*day-time.Minute)
		stop := domain.LogDrainStop{UpTo: claim.UpTo, Failures: 9, StatusCode: 503, Error: drainFailed.Error}

		lost := claim
		lost.Token = newID()
		stopped, err := f.q.StopLogDrain(ctx, logDrainTestScope, lost, stop)
		require.NoError(t, err)
		assert.False(t, stopped, "a node without the lease stopped the drain")
		assert.True(t, f.read(t, ctx).Enabled)
		assert.Empty(t, f.entries(t, ctx))

		// The entry cannot be written: the drain stays on.
		_, err = testDB.Pool.Exec(ctx, `ALTER TABLE record_entries ADD CONSTRAINT refuse_stop CHECK (action <> 'log_drain.stopped') NOT VALID`)
		require.NoError(t, err)
		_, err = f.q.StopLogDrain(ctx, logDrainTestScope, claim, stop)
		_, dropErr := testDB.Pool.Exec(ctx, `ALTER TABLE record_entries DROP CONSTRAINT refuse_stop`)
		require.NoError(t, dropErr)
		require.Error(t, err)
		assert.True(t, f.read(t, ctx).Enabled, "the drain stopped before its entry")

		stopped, err = f.q.StopLogDrain(ctx, logDrainTestScope, claim, stop)
		require.NoError(t, err)
		require.True(t, stopped)
		drain := f.read(t, ctx)
		assert.False(t, drain.Enabled)
		assert.Equal(t, domain.LogDrainStopped, drain.State)
		assert.NotNil(t, drain.StoppedAt)
		entries := f.entries(t, ctx)
		require.Len(t, entries, 1)
		assert.Equal(t, domain.AuditActionLogDrainStopped, entries[0]["action"])
		assert.Equal(t, drainFailed.Error, entries[0]["last_error"])
		assert.Equal(t, f.drain.Name, entries[0]["drain_name"])
		assert.NotEmpty(t, entries[0]["failing_since"])
		f.due(t, ctx)
		assert.Empty(t, f.claim(t, ctx, 10), "a stopped drain is claimed")

		// A person turns it on: the same batch, with nothing of the old failure left.
		f.enable(t, ctx, true)
		drain = f.read(t, ctx)
		assert.Equal(t, domain.LogDrainActive, drain.State)
		assert.Nil(t, drain.StoppedAt)
		again := f.claim(t, ctx, 10)
		require.Len(t, again, 1)
		assert.Equal(t, claim.UpTo, again[0].UpTo)
		assert.Zero(t, again[0].FailingFor)
		assert.Zero(t, again[0].Failures)
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, again[0])))
	})

	t.Run("EVT-197 only turning a drain on clears how long it failed", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.enable(t, ctx, true)
		assert.Equal(t, domain.LogDrainFailing, f.read(t, ctx).State, "a drain that was on started anew")

		f.enable(t, ctx, false)
		assert.Equal(t, domain.LogDrainDisabled, f.read(t, ctx).State)
		claim := domain.LogDrainClaim{Drain: *f.drain, Token: newID()}
		stopped, err := f.q.StopLogDrain(ctx, logDrainTestScope, claim, domain.LogDrainStop{Error: "x"})
		require.NoError(t, err)
		assert.False(t, stopped, "a drain a person turned off was stopped")
		assert.Empty(t, f.entries(t, ctx))
	})

	t.Run("EVT-038 a stop and a turn on of another project's drain change nothing", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		other := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		claim := f.claim(t, ctx, 10)[0]
		claim.Drain.ProjectID = other.drain.ProjectID
		stopped, err := f.q.StopLogDrain(ctx, logDrainTestScope, claim, domain.LogDrainStop{Error: "x"})
		require.NoError(t, err)
		assert.False(t, stopped)
		f.enable(t, ctx, false)
		require.ErrorIs(t, f.q.UpdateLogDrain(ctx, f.drain.ID, other.drain.ProjectID, map[string]any{"enabled": true}), store.ErrLogDrainNotFound)
		assert.False(t, f.read(t, ctx).Enabled)
	})

	t.Run("EVT-197 a stop and a turn on at once end in one of the two", func(t *testing.T) {
		for range 10 {
			mustClean(t, ctx)
			f := newLogDrainFixture(t, ctx)
			f.feedRun(t, ctx, 1)
			f.fail(t, ctx)
			f.due(t, ctx)
			claim := f.claim(t, ctx, 10)[0]
			wg := tasks.New(t)
			wg.Go(func() {
				_, err := f.q.StopLogDrain(ctx, logDrainTestScope, claim, domain.LogDrainStop{UpTo: claim.UpTo, Error: "x"})
				assert.NoError(t, err)
			})
			wg.Go(func() {
				assert.NoError(t, f.q.UpdateLogDrain(ctx, f.drain.ID, f.drain.ProjectID, map[string]any{"enabled": true}))
			})
			wg.Wait()
			drain := f.read(t, ctx)
			assert.Equal(t, drain.Enabled, drain.StoppedAt == nil, "enabled %v, stopped at %v", drain.Enabled, drain.StoppedAt)
		}
	})
}

func TestLogDrainAge(t *testing.T) {
	ctx := context.Background()
	const day = 24 * time.Hour

	t.Run("EVT-199 a working drain over 7 days behind drops its old runs and says so", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.workedFor(t, ctx, day)
		first, second := f.feedRun(t, ctx, 1), f.feedRun(t, ctx, 1)
		f.moveTime(t, ctx, 8*day)
		fresh := f.feedRun(t, ctx, 1)
		f.due(t, ctx)

		claims := f.claim(t, ctx, 1)
		require.Len(t, claims, 1)
		require.True(t, claims[0].Overdue)
		lost := claims[0]
		lost.Token = newID()
		_, held, err := f.q.DropOverdueLogDrainRuns(ctx, logDrainTestScope, lost, logDrainTestRetention)
		require.NoError(t, err)
		assert.False(t, held)
		assert.Empty(t, f.entries(t, ctx), "a node without the lease wrote an entry")

		runs, held, err := f.q.DropOverdueLogDrainRuns(ctx, logDrainTestScope, claims[0], logDrainTestRetention)
		require.NoError(t, err)
		require.True(t, held)
		assert.Equal(t, int64(2), runs, "the old runs after the batch go too")
		entries := f.entries(t, ctx)
		require.Len(t, entries, 1)
		assert.Equal(t, map[string]any{
			"action": domain.AuditActionLogDrainRunsDropped, "run_count": float64(2), "run_ids": []any{first.ID, second.ID},
			"reason": domain.LogDrainDeadOverdue, "drain_name": f.drain.Name,
		}, entries[0])

		drain := f.read(t, ctx)
		assert.True(t, drain.Enabled, "a drain that works was turned off")
		assert.Equal(t, domain.LogDrainActive, drain.State)
		next := f.claim(t, ctx, 10)
		require.Len(t, next, 1)
		assert.False(t, next[0].Overdue)
		assert.Equal(t, []string{fresh.ID}, runIDsOf(f.batch(t, ctx, next[0])))
	})

	t.Run("EVT-199 runs that waited through a pause are sent, not dropped", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.workedFor(t, ctx, 30*day)
		run := f.feedRun(t, ctx, 1)
		// Nothing claims for 8 days.
		f.moveTime(t, ctx, 8*day)
		assert.Zero(t, f.sweep(t, ctx).Expired)

		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.False(t, claims[0].Overdue, "the pause used up the time of the run")
		assert.Equal(t, []string{run.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
	})

	t.Run("EVT-199 a batch with one run inside the 7 days is sent whole", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.workedFor(t, ctx, 30*day)
		f.feedRun(t, ctx, 1)
		f.moveTime(t, ctx, 8*day)
		f.feedRun(t, ctx, 1)
		_, err := testDB.Pool.Exec(ctx, `UPDATE log_drain_cursors SET working_since = now() - interval '30 days'`)
		require.NoError(t, err)
		f.due(t, ctx)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.False(t, claims[0].Overdue)
	})

	t.Run("EVT-199 a drain that fails or never worked has no overdue batch", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.moveTime(t, ctx, 8*day)
		f.due(t, ctx)
		claim := f.claim(t, ctx, 10)[0]
		assert.False(t, claim.Overdue, "a drain that never sent dropped a run")
		_, err := f.q.DeferLogDrain(ctx, claim, domain.LogDrainRetry{UpTo: claim.UpTo, Answer: drainFailed})
		require.NoError(t, err)
		f.moveTime(t, ctx, 8*day)
		f.due(t, ctx)
		assert.False(t, f.claim(t, ctx, 10)[0].Overdue)
	})

	t.Run("EVT-199 the sweep keeps old runs for a drain that is on and takes them from one that is off", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.moveTime(t, ctx, 8*day)
		fresh := f.feedRun(t, ctx, 1)
		assert.Zero(t, f.sweep(t, ctx).Expired)
		assert.Equal(t, 3, f.feedLeft(t, ctx), "a run went before the project was told")

		f.enable(t, ctx, false)
		assert.Equal(t, int64(2), f.sweep(t, ctx).Expired)
		assert.Equal(t, 1, f.feedLeft(t, ctx))
		f.enable(t, ctx, true)
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, []string{fresh.ID}, runIDsOf(f.batch(t, ctx, claims[0])))
	})

	t.Run("EVT-199 the sweep never cuts a batch whose end is fixed", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.moveTime(t, ctx, 8*day)
		f.feedRun(t, ctx, 1)
		f.fail(t, ctx)
		f.enable(t, ctx, false)
		assert.Zero(t, f.sweep(t, ctx).Expired, "half of a batch went")
		assert.Equal(t, 2, f.feedLeft(t, ctx))
		f.moveTime(t, ctx, 8*day)
		assert.Equal(t, int64(2), f.sweep(t, ctx).Expired)
		assert.Zero(t, f.feedLeft(t, ctx))
	})

	t.Run("EVT-199 a run one drain still needs stays when another drain of the project is off", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		second := mustCreateEnabledDrain(t, ctx, f.q, f.drain.ProjectID)
		f.feedRun(t, ctx, 1)
		f.moveTime(t, ctx, 8*day)
		f.enable(t, ctx, false)
		assert.Equal(t, int64(1), f.sweep(t, ctx).Expired)
		assert.Equal(t, 1, f.feedLeft(t, ctx))
		claims := f.claim(t, ctx, 10)
		require.Len(t, claims, 1)
		assert.Equal(t, second.ID, claims[0].Drain.ID)
	})

	t.Run("EVT-199 a drain that is off and that the relay did not see is swept too", func(t *testing.T) {
		mustClean(t, ctx)
		f := newLogDrainFixture(t, ctx)
		f.feedRun(t, ctx, 1)
		f.enable(t, ctx, false)
		f.moveTime(t, ctx, 8*day)
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM log_drain_cursors`)
		require.NoError(t, err)
		f.sweep(t, ctx)
		assert.Equal(t, int64(1), f.sweep(t, ctx).Expired)
		assert.Zero(t, f.feedLeft(t, ctx))
	})

	t.Run("EVT-189 a drop and a stop need a system scope", func(t *testing.T) {
		q := mustStore(t)
		_, _, err := q.DropOverdueLogDrainRuns(ctx, store.SystemScope{}, domain.LogDrainClaim{}, time.Hour)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.StopLogDrain(ctx, store.SystemScope{}, domain.LogDrainClaim{}, domain.LogDrainStop{})
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}

func TestLogDrainStateMigrationKeepsTheShapeOfADrain(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	f := newLogDrainFixture(t, ctx)
	read := func(direction string) string {
		sql, err := os.ReadFile("../../migrations/000140_log_drain_state." + direction + ".sql")
		require.NoError(t, err)
		return string(sql)
	}
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(ctx)) }()
	_, err = tx.Exec(ctx, read("down"))
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE log_drains SET drain_type = 'datadog'`)
	require.NoError(t, err)
	// Row level security applies to the role that migrates, as it does where that role is no superuser.
	_, err = tx.Exec(ctx, `
		CREATE ROLE drain_migrator NOLOGIN;
		GRANT USAGE ON SCHEMA public TO drain_migrator;
		ALTER TABLE log_drains OWNER TO drain_migrator;
		ALTER TABLE log_drain_cursors OWNER TO drain_migrator;
		SET LOCAL ROLE drain_migrator`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, read("up"))
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `RESET ROLE`)
	require.NoError(t, err)
	var drainType string
	require.NoError(t, tx.QueryRow(ctx, `SELECT drain_type FROM log_drains WHERE id = $1`, f.drain.ID).Scan(&drainType))
	assert.Equal(t, domain.LogDrainTypeHTTP, drainType, "the type had no effect, so the drain got the generic shape")
}
