//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

const retentionDay = 24 * time.Hour

type retentionFixture struct {
	t    *testing.T
	ctx  context.Context
	db   *testutil.TestDB
	q    *store.Queries
	job  *domain.Job
	pass *scheduler.Retention
}

// newRetentionFixture runs the jobs as the application role on connections that
// never set a project, as a worker's pool does.
func newRetentionFixture(t *testing.T) retentionFixture {
	t.Helper()
	ctx := context.Background()
	db := getTestDB(t)
	intTestClean(t, ctx)
	q := store.New(db.Pool)

	cfg := db.Pool.Config().Copy()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	app, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(app.Close)
	appQueries := store.New(app)

	return retentionFixture{
		t: t, ctx: ctx, db: db, q: q,
		job: intCreateJob(t, ctx, q, intNewID()),
		pass: scheduler.NewRetention(scheduler.RetentionConfig{
			Store:       appQueries,
			Projects:    projects.NewPurger(appQueries),
			Connections: projects.NewConnections(appQueries),
			Locker:      appQueries,
			Logger:      slog.New(slog.DiscardHandler),
		}),
	}
}

func (f retentionFixture) exec(query string, args ...any) {
	f.t.Helper()
	_, err := f.db.Pool.Exec(f.ctx, query, args...)
	require.NoError(f.t, err)
}

func (f retentionFixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.Pool.QueryRow(f.ctx, query, args...).Scan(&n))
	return n
}

// run stores a run of job in state, finished the given time ago.
func (f retentionFixture) run(job *domain.Job, state domain.RunStateName, finishedAgo time.Duration) string {
	f.t.Helper()
	id := intNewID()
	var reason *string
	if state == domain.RunStateFailed || state == domain.RunStateDeadLetter {
		reason = new("job_error")
	}
	at := time.Now().Add(-finishedAgo)
	f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, created_at, finished_at, failure_reason)
		VALUES ($1, $2, $3, $4, 1, 'manual', $5, $5, $6)`, id, job.ID, job.ProjectID, string(state), at, reason)
	return id
}

func (f retentionFixture) exists(runID string) bool {
	f.t.Helper()
	return f.count(`SELECT count(*) FROM runs WHERE id = $1`, runID) == 1
}

// children gives a run one row in each table that hangs off it.
func (f retentionFixture) children(runID string) {
	f.t.Helper()
	f.exec(`INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation)
		SELECT id, project_id, attempt, ready_generation FROM runs WHERE id = $1`, runID)
	f.exec(`INSERT INTO run_events (run_id, type) VALUES ($1, 'log')`, runID)
	f.exec(`INSERT INTO run_outputs (run_id, output_key, value) VALUES ($1, 'k', '1')`, runID)
	f.exec(`INSERT INTO run_state (run_id, state_key, value) VALUES ($1, 'k', '1')`, runID)
	f.exec(`INSERT INTO run_checkpoints (run_id, sequence, state) VALUES ($1, 1, '{}')`, runID)
	f.exec(`INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, expires_at)
		VALUES ($1, $1, $2, 'job_run', $3, now())`, intNewID(), f.job.ProjectID, runID)
}

func (f retentionFixture) childRows(runID string) int {
	f.t.Helper()
	return f.count(`SELECT
		(SELECT count(*) FROM run_attempts WHERE run_id = $1) +
		(SELECT count(*) FROM run_events WHERE run_id = $1) +
		(SELECT count(*) FROM run_outputs WHERE run_id = $1) +
		(SELECT count(*) FROM run_state WHERE run_id = $1) +
		(SELECT count(*) FROM run_checkpoints WHERE run_id = $1) +
		(SELECT count(*) FROM run_waits WHERE job_run_id = $1)`, runID)
}

func (f retentionFixture) settings(projectID string, runsDays int, deadLetterDays *int) {
	f.t.Helper()
	f.exec(`INSERT INTO project_settings (project_id, retention_runs_days, retention_dead_letter_days) VALUES ($1, $2, $3)`,
		projectID, runsDays, deadLetterDays)
}

func TestRetentionRuns(t *testing.T) {
	t.Run("RUNS-255 a run past its project's retention is deleted with its child rows", func(t *testing.T) {
		f := newRetentionFixture(t)
		f.settings(f.job.ProjectID, 7, nil)
		old := f.run(f.job, domain.RunStateCompleted, 8*retentionDay)
		young := f.run(f.job, domain.RunStateCompleted, 6*retentionDay)
		f.children(old)
		f.children(young)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		assert.False(t, f.exists(old))
		assert.Zero(t, f.childRows(old))
		assert.True(t, f.exists(young))
		assert.Equal(t, 6, f.childRows(young))
		assert.Equal(t, 1, f.count(`SELECT count(*) FROM event_outbox WHERE topic = 'run.deleted' AND aggregate_id = $1`, old))
	})

	t.Run("RUNS-255 a pass takes as many batches of 500 as there is work", func(t *testing.T) {
		f := newRetentionFixture(t)
		f.exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, created_at, finished_at)
			SELECT uuidv7(), $1, $2, 'completed', 1, 'manual', now() - interval '31 days', now() - interval '31 days'
			FROM generate_series(1, 1101)`, f.job.ID, f.job.ProjectID)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		assert.Zero(t, f.count(`SELECT count(*) FROM runs WHERE project_id = $1`, f.job.ProjectID))
	})

	t.Run("RUNS-257 a run that is not final is never deleted however old", func(t *testing.T) {
		f := newRetentionFixture(t)
		f.settings(f.job.ProjectID, 1, new(1))
		const old = 400 * retentionDay
		unfinished := map[string]domain.RunStateName{}
		for _, state := range domain.RunStates() {
			if state.IsFinal() {
				continue
			}
			// The state decides, not the finish time: a run carrying a stale one
			// stays too.
			stamped := f.run(f.job, state, old)
			plain := f.run(f.job, state, old)
			f.exec(`UPDATE runs SET finished_at = NULL WHERE id = $1`, plain)
			f.children(stamped)
			f.children(plain)
			unfinished[stamped], unfinished[plain] = state, state
		}
		require.Len(t, unfinished, 10, "two runs in each of the five states that are not final")
		finished := f.run(f.job, domain.RunStateCompleted, old)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		require.False(t, f.exists(finished), "the pass deletes an old final run")
		for id, state := range unfinished {
			assert.True(t, f.exists(id), "%s run is kept", state)
			assert.Equal(t, 6, f.childRows(id), "%s run keeps its rows", state)
		}
	})

	t.Run("RUNS-258 dead_letter is deleted by the same rule as the other final states", func(t *testing.T) {
		f := newRetentionFixture(t)
		states := []domain.RunStateName{
			domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut,
			domain.RunStateExpired, domain.RunStateCanceled, domain.RunStateDeadLetter,
		}
		old, young := make([]string, 0, len(states)), make([]string, 0, len(states))
		for _, state := range states {
			old = append(old, f.run(f.job, state, 31*retentionDay))
			young = append(young, f.run(f.job, state, 29*retentionDay))
		}

		require.NoError(t, f.pass.RunOnce(f.ctx))

		for i, state := range states {
			assert.False(t, f.exists(old[i]), "%s past 30 days", state)
			assert.True(t, f.exists(young[i]), "%s inside 30 days", state)
		}
	})

	t.Run("RUNS-258 a project may keep dead letters longer than its other runs", func(t *testing.T) {
		f := newRetentionFixture(t)
		f.settings(f.job.ProjectID, 30, new(60))
		completed := f.run(f.job, domain.RunStateCompleted, 31*retentionDay)
		kept := f.run(f.job, domain.RunStateDeadLetter, 31*retentionDay)
		old := f.run(f.job, domain.RunStateDeadLetter, 61*retentionDay)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		assert.False(t, f.exists(completed))
		assert.True(t, f.exists(kept))
		assert.False(t, f.exists(old))
	})

	t.Run("RUNS-262 engine rows are kept seven days after the run ends", func(t *testing.T) {
		f := newRetentionFixture(t)
		f.settings(f.job.ProjectID, 1, nil)
		const week = 7 * retentionDay
		inside := f.run(f.job, domain.RunStateCompleted, week-time.Hour)
		past := f.run(f.job, domain.RunStateCompleted, week+time.Minute)
		for _, id := range []string{inside, past} {
			f.exec(`INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
				VALUES ($1, 1, now() - interval '30 days')`, id)
		}

		require.NoError(t, f.pass.RunOnce(f.ctx))

		rows := func(id string) int {
			return f.count(`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, id)
		}
		assert.False(t, f.exists(inside), "the run itself is past the project's retention")
		assert.Equal(t, 1, rows(inside))
		assert.Zero(t, rows(past))
	})

	t.Run("DB-027 each project is deleted in a transaction of its own", func(t *testing.T) {
		f := newRetentionFixture(t)
		other := intCreateJob(t, f.ctx, f.q, intNewID())
		refused := f.run(f.job, domain.RunStateCompleted, 31*retentionDay)
		deleted := f.run(other, domain.RunStateCompleted, 31*retentionDay)
		f.exec(`CREATE OR REPLACE FUNCTION retention_test_refuse() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
		f.exec(`CREATE TRIGGER retention_test_refuse BEFORE DELETE ON runs FOR EACH ROW
			WHEN (OLD.project_id = '` + f.job.ProjectID + `'::uuid) EXECUTE FUNCTION retention_test_refuse()`)
		t.Cleanup(func() {
			f.exec(`DROP TRIGGER retention_test_refuse ON runs`)
			f.exec(`DROP FUNCTION retention_test_refuse()`)
		})

		require.ErrorContains(t, f.pass.RunOnce(f.ctx), "refused")

		assert.True(t, f.exists(refused))
		assert.False(t, f.exists(deleted))
	})
}

func TestRetentionPurgesConnections(t *testing.T) {
	t.Run("PROJ-054 the scheduler purges a connection revoked more than thirty days ago", func(t *testing.T) {
		f := newRetentionFixture(t)
		environmentID := intNewID()
		f.exec(`INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'production', 'production')`,
			environmentID, f.job.ProjectID)
		revoked := func(account string, ago time.Duration) {
			f.exec(`INSERT INTO connections (project_id, environment_id, provider, external_account_id, state, revoked_at)
				VALUES ($1, $2, 'openai', $3, 'revoked', $4)`,
				f.job.ProjectID, environmentID, account, time.Now().Add(-ago))
		}
		revoked("old", 31*retentionDay)
		revoked("recent", 29*retentionDay)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		assert.Equal(t, 1, f.count(`SELECT count(*) FROM connections WHERE project_id = $1`, f.job.ProjectID))
		assert.Equal(t, 1, f.count(`SELECT count(*) FROM connections WHERE external_account_id = 'recent'`))
	})
}

func TestRetentionWaitsForTheExport(t *testing.T) {
	t.Run("EVT-069 RUNS-260 runs and events are kept while an event over 6 hours old is not exported", func(t *testing.T) {
		for name, column := range map[string]string{"not exported": "now()", "not published": "NULL"} {
			f := newRetentionFixture(t)
			run := f.run(f.job, domain.RunStateCompleted, 31*retentionDay)
			event := intNewID()
			f.exec(`INSERT INTO events (id, project_id, source_id, received_at) VALUES ($1, $2, $3, now() - interval '31 days')`,
				event, f.job.ProjectID, intNewID())
			kept := func() (runs, events int) {
				return f.count(`SELECT count(*) FROM runs WHERE id = $1`, run), f.count(`SELECT count(*) FROM events WHERE id = $1`, event)
			}
			f.exec(`DELETE FROM event_outbox`)
			f.exec(`INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload, created_at, published_at)
				VALUES ($1, 'run.completed', 'run', 'r', '{}', now() - interval '6 hours 1 minute', `+column+`)`, f.job.ProjectID)

			require.NoError(t, f.pass.RunOnce(f.ctx))
			runs, events := kept()
			assert.Equal(t, 1, runs, "%s for 6 h 01 min", name)
			assert.Equal(t, 1, events, "%s for 6 h 01 min", name)

			f.exec(`UPDATE event_outbox SET created_at = now() - interval '5 hours 59 minutes'`)
			require.NoError(t, f.pass.RunOnce(f.ctx))
			runs, events = kept()
			assert.Zero(t, runs, "%s for 5 h 59 min", name)
			assert.Zero(t, events, "%s for 5 h 59 min", name)
		}
	})
}

func TestRetentionDeliveries(t *testing.T) {
	const month = 30 * retentionDay
	// add stores a delivery in each table, made the given time ago.
	add := func(f retentionFixture, channel, webhookStatus, notificationStatus string, ago time.Duration) (webhook, notification string) {
		webhook, notification = intNewID(), intNewID()
		at := time.Now().Add(-ago)
		f.exec(`INSERT INTO webhook_deliveries (id, webhook_url, project_id, status, created_at) VALUES ($1, 'https://example.com', $2, $3, $4)`,
			webhook, f.job.ProjectID, webhookStatus, at)
		f.exec(`INSERT INTO notification_deliveries (id, channel_id, project_id, event_type, status, created_at) VALUES ($1, $2, $3, 'run.completed', $4, $5)`,
			notification, channel, f.job.ProjectID, notificationStatus, at)
		return webhook, notification
	}
	channel := func(f retentionFixture) string {
		id := intNewID()
		f.exec(`INSERT INTO notification_channels (id, project_id, channel_type, name, config) VALUES ($1, $2, 'webhook', 'c', '\x00')`,
			id, f.job.ProjectID)
		return id
	}

	t.Run("EVT-148 final deliveries past 30 days are deleted and unfinished ones stay", func(t *testing.T) {
		f := newRetentionFixture(t)
		c := channel(f)
		exists := func(table, id string) bool {
			return f.count(`SELECT count(*) FROM `+table+` WHERE id = $1`, id) == 1
		}
		for _, tc := range []struct {
			webhook, notification string
			ago                   time.Duration
			kept                  bool
		}{
			{"delivered", "delivered", month + time.Minute, false},
			{"dead", "failed", month + time.Minute, false},
			{"delivered", "delivered", month - time.Minute, true},
			{"dead", "failed", month - time.Minute, true},
			{"pending", "pending", 12 * month, true},
			{"pending", "processing", 12 * month, true},
		} {
			webhook, notification := add(f, c, tc.webhook, tc.notification, tc.ago)

			require.NoError(t, f.pass.RunOnce(f.ctx))

			assert.Equal(t, tc.kept, exists("webhook_deliveries", webhook), "webhook %s, %s old", tc.webhook, tc.ago)
			assert.Equal(t, tc.kept, exists("notification_deliveries", notification), "notification %s, %s old", tc.notification, tc.ago)
		}
	})

	t.Run("EVT-148 a pass takes as many batches of 2,000 as there is work", func(t *testing.T) {
		f := newRetentionFixture(t)
		c := channel(f)
		f.exec(`INSERT INTO webhook_deliveries (webhook_url, project_id, status, created_at)
			SELECT 'https://example.com', $1, 'delivered', now() - interval '31 days' FROM generate_series(1, 4001)`, f.job.ProjectID)
		f.exec(`INSERT INTO notification_deliveries (channel_id, project_id, event_type, status, created_at)
			SELECT $1, $2, 'run.completed', 'failed', now() - interval '31 days' FROM generate_series(1, 4001)`, c, f.job.ProjectID)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		assert.Zero(t, f.count(`SELECT count(*) FROM webhook_deliveries`))
		assert.Zero(t, f.count(`SELECT count(*) FROM notification_deliveries`))
	})
}

func TestRetentionHealthScores(t *testing.T) {
	t.Run("INS-048 a score no call touched for 30 days is deleted and an active one kept", func(t *testing.T) {
		f := newRetentionFixture(t)
		score := func(url string, age time.Duration) string {
			key := dispatch.EndpointKey(f.job.ProjectID, "", url)
			f.exec(`INSERT INTO endpoint_health_scores (endpoint_url, updated_at) VALUES ($1, now() - make_interval(secs => $2))`, key, age.Seconds())
			return key
		}
		score("https://example.com/idle", store.EndpointHealthKept+time.Hour)
		score("https://example.com/idle-long", 2*store.EndpointHealthKept)
		recent := score("https://example.com/recent", store.EndpointHealthKept-time.Hour)
		active := score("https://example.com/active", 0)

		require.NoError(t, f.pass.RunOnce(f.ctx))

		var left []string
		require.NoError(t, f.db.Pool.QueryRow(f.ctx, `SELECT array_agg(endpoint_url) FROM endpoint_health_scores`).Scan(&left))
		assert.ElementsMatch(t, []string{recent, active}, left)
	})
}
