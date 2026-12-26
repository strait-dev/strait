//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
)

// deliver fires due timers until the events sent so far have reached every wait they can.
func (s *timerStack) deliver(t *testing.T) (batches int) {
	t.Helper()
	for ; batches < 50; batches++ {
		var due int
		require.NoError(t, s.db.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM timers WHERE kind IN ('event_delivery', 'event_match') AND fire_at <= now()`).Scan(&due))
		if due == 0 {
			return batches
		}
		_, err := s.driver.FireDue(context.Background())
		require.NoError(t, err)
	}
	t.Fatal("the events are still not delivered")
	return batches
}

func (s *timerStack) scope(t *testing.T) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	return scope
}

// send stores an event that reaches every wait on key.
func (s *timerStack) send(t *testing.T, key, payload string) (eventID string) {
	t.Helper()
	return s.sendTo(t, key, payload, domain.EventReach{AnyEnvironment: true, Jobs: true, Pipelines: true})
}

func (s *timerStack) sendTo(t *testing.T, key, payload string, reach domain.EventReach) (eventID string) {
	t.Helper()
	event := &domain.KeyEvent{EventKey: key, Payload: json.RawMessage(payload), Reach: reach, SentBy: "test"}
	require.NoError(t, s.queries.SendKeyEvent(context.Background(), s.scope(t), event))
	return event.ID
}

func waitStep(ref, key string, dependsOn ...string) domain.PipelineStep {
	return domain.PipelineStep{
		StepRef: ref, StepType: domain.PipelineStepTypeWaitForEvent, EventKey: key, EventTimeoutSecs: 600, DependsOn: dependsOn,
	}
}

// runRow is a job run that executes now.
func (s *timerStack) runningJob(t *testing.T) *domain.JobRun {
	t.Helper()
	job, err := s.queries.GetJob(context.Background(), s.jobID)
	require.NoError(t, err)
	running := domain.RunStateRunning
	return testutil.MustCreateRun(t, context.Background(), s.queries, job, &testutil.RunOpts{Status: &running})
}

// jobWait makes the run wait for key.
func (s *timerStack) jobWait(t *testing.T, run *domain.JobRun, key string) (waitID string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.queries.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
	now := time.Now()
	wait := &domain.EventTrigger{
		ID: uuid.Must(uuid.NewV7()).String(), EventKey: key, ProjectID: s.project, SourceType: domain.EventSourceJobRun,
		JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 600, RequestedAt: now,
		ExpiresAt: now.Add(10 * time.Minute), TriggerType: domain.TriggerTypeEvent,
	}
	require.NoError(t, s.queries.CreateEventTrigger(ctx, wait))
	return wait.ID
}

// waitRow is a wait and the run that holds it.
type waitRow struct {
	Wait, Run, Payload string
}

func (s *timerStack) waitRow(t *testing.T, runID, key string) waitRow {
	t.Helper()
	var row waitRow
	require.NoError(t, s.db.Pool.QueryRow(context.Background(), `
		SELECT w.status, r.state, COALESCE(w.response_payload::text, '')
		FROM run_waits w JOIN runs r ON r.id = w.run_id WHERE w.run_id = $1 AND w.event_key = $2`, runID, key).
		Scan(&row.Wait, &row.Run, &row.Payload))
	return row
}

func (s *timerStack) countRows(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func TestConform_EventWakesEveryWaitOnItsKey(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-105 one event wakes the waits of two pipeline runs and of a job run on its key", func(t *testing.T) {
		s := newTimerStack(t)
		one, two := s.run(t, waitStep("wait", "go")), s.run(t, waitStep("wait", "go"))
		other := s.run(t, waitStep("wait", "stay"))
		job := s.runningJob(t)
		s.jobWait(t, job, "go")

		eventID := s.send(t, "go", `{"n":1}`)
		s.deliver(t)

		for _, run := range []*domain.PipelineRun{one, two} {
			assert.Equal(t, waitRow{Wait: "received", Run: "completed", Payload: `{"n": 1}`}, s.waitRow(t, run.ID, "go"))
			assert.JSONEq(t, `{"n":1}`, string(s.step(t, run.ID, "wait").Output))
		}
		assert.Equal(t, waitRow{Wait: "received", Run: "queued", Payload: `{"n": 1}`}, s.waitRow(t, job.ID, "go"))
		assert.Equal(t, 1, s.countRows(t, `SELECT count(*) FROM run_checkpoints WHERE run_id = $1 AND state = '{"n":1}'`, job.ID))
		assert.Equal(t, "waiting", s.waitRow(t, other.ID, "stay").Wait)
		assert.Equal(t, 3, s.countRows(t, `SELECT count(*) FROM run_waits WHERE matched_event_id = $1 AND sent_by = 'test'`, eventID))
		assert.Equal(t, 1, s.countRows(t, `SELECT count(*) FROM events WHERE id = $1 AND delivered_at IS NOT NULL`, eventID))
	})

	t.Run("PIPE-105 thousands of waits on one key are woken in batches", func(t *testing.T) {
		s := newTimerStack(t)
		const waits = 1200
		_, err := s.db.Pool.Exec(ctx, `
			WITH parked AS (
				INSERT INTO runs (id, kind, project_id, definition_id, state, created_at, started_at)
				SELECT uuidv7(), r.kind, r.project_id, r.definition_id, 'waiting', now(), now()
				FROM runs r, generate_series(1, $2) WHERE r.id = $1
				RETURNING id, project_id
			)
			INSERT INTO run_waits (id, event_key, project_id, source_type, job_run_id, status, timeout_secs, requested_at, expires_at, trigger_type)
			SELECT uuidv7()::text, 'many', project_id, 'job_run', id, 'waiting', 600, now(), now() + interval '10 minutes', 'event' FROM parked`,
			s.runningJob(t).ID, waits)
		require.NoError(t, err)

		s.send(t, "many", `{}`)
		batches := s.deliver(t)

		assert.Equal(t, waits, s.countRows(t, `SELECT count(*) FROM run_waits w JOIN runs r ON r.id = w.run_id
			WHERE w.event_key = 'many' AND w.status = 'received' AND r.state = 'queued'`))
		assert.GreaterOrEqual(t, batches, 3, "no transaction holds more than one batch of runs")
	})

	t.Run("PIPE-105 a run that cannot move does not hold back the others", func(t *testing.T) {
		s := newTimerStack(t)
		runs := []*domain.PipelineRun{s.run(t, waitStep("wait", "go")), s.run(t, waitStep("wait", "go")), s.run(t, waitStep("wait", "go"))}
		_, err := s.db.Pool.Exec(ctx, fmt.Sprintf(`
			CREATE FUNCTION refuse_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
			CREATE TRIGGER refuse_wait BEFORE UPDATE ON run_waits FOR EACH ROW
			WHEN (NEW.status = 'received' AND NEW.pipeline_run_id = '%s') EXECUTE FUNCTION refuse_wait()`, runs[1].ID))
		require.NoError(t, err)
		drop := func() {
			_, err := s.db.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS refuse_wait ON run_waits; DROP FUNCTION IF EXISTS refuse_wait()`)
			require.NoError(t, err)
		}
		t.Cleanup(drop)

		s.send(t, "go", `{}`)
		for range 3 {
			s.fire(t, store.TimerEventDelivery, store.TimerEventMatch)
		}

		assert.Equal(t, "received", s.waitRow(t, runs[0].ID, "go").Wait)
		assert.Equal(t, waitRow{Wait: "waiting", Run: "running"}, s.waitRow(t, runs[1].ID, "go"))
		assert.Equal(t, "received", s.waitRow(t, runs[2].ID, "go").Wait)

		drop()
		s.fire(t, store.TimerEventMatch)
		assert.Equal(t, "received", s.waitRow(t, runs[1].ID, "go").Wait, "the event is still there for it")
	})
}

func TestConform_EarlyEvents(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-105 an event that came after the run started ends a wait opened later", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600}, waitStep("wait", "early", "nap"))
		s.send(t, "early", `{"n":1}`)
		s.deliver(t)

		require.Equal(t, 1, s.fire(t, store.TimerSleep))
		s.deliver(t)

		assert.Equal(t, waitRow{Wait: "received", Run: "completed", Payload: `{"n": 1}`}, s.waitRow(t, run.ID, "early"))
	})

	t.Run("PIPE-105 an event that came before the run was created does not count", func(t *testing.T) {
		s := newTimerStack(t)
		s.send(t, "early", `{}`)
		run := s.run(t, waitStep("wait", "early"))
		s.deliver(t)

		assert.Equal(t, "waiting", s.waitRow(t, run.ID, "early").Wait)
		assert.Zero(t, s.countRows(t, `SELECT count(*) FROM timers WHERE kind = 'event_match'`))
	})

	t.Run("PIPE-105 a run uses each event once, the oldest first", func(t *testing.T) {
		s := newTimerStack(t)
		job := s.runningJob(t)
		s.send(t, "page", `{"n":1}`)
		s.send(t, "page", `{"n":2}`)
		s.deliver(t)

		var payloads []string
		for range 3 {
			waitID := s.jobWait(t, job, "page")
			s.deliver(t)
			var status, payload string
			require.NoError(t, s.db.Pool.QueryRow(ctx,
				`SELECT status, COALESCE(response_payload::text, '') FROM run_waits WHERE id = $1`, waitID).Scan(&status, &payload))
			payloads = append(payloads, strings.TrimSpace(status+" "+payload))
			if status == "received" {
				require.NoError(t, s.queries.UpdateRunStatus(ctx, job.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
			}
		}

		assert.Equal(t, []string{`received {"n": 1}`, `received {"n": 2}`, "waiting"}, payloads)
	})

	t.Run("PIPE-105 two open waits of one run take two events, the longest open the oldest", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			waitStep("first", "k"), waitStep("second", "k", "nap"))
		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		s.send(t, "k", `{"n":1}`)
		s.send(t, "k", `{"n":2}`)
		s.deliver(t)

		assert.JSONEq(t, `{"n":1}`, string(s.step(t, run.ID, "first").Output))
		assert.JSONEq(t, `{"n":2}`, string(s.step(t, run.ID, "second").Output))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("PIPE-105 a filter passes over the events that do not fit it", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithWaitFilter(func(filter, payload json.RawMessage) (bool, error) {
			return strings.Contains(string(payload), "paid"), nil
		})
		step := waitStep("wait", "order")
		step.EventFilterExpr = json.RawMessage(`{"eq":[["state","paid"]]}`)
		run := s.run(t, step)
		for range 20 {
			s.send(t, "order", `{"state":"new"}`)
		}
		s.deliver(t)
		require.Equal(t, "waiting", s.waitRow(t, run.ID, "order").Wait)

		s.send(t, "order", `{"state":"paid"}`)
		s.deliver(t)

		assert.Equal(t, waitRow{Wait: "received", Run: "completed", Payload: `{"state": "paid"}`}, s.waitRow(t, run.ID, "order"))
	})
}

func TestConform_EventReach(t *testing.T) {
	s := newTimerStack(t)
	env, elsewhere := s.environment(t, "a"), s.environment(t, "b")
	start := func(t *testing.T) (pipeline *domain.PipelineRun, job *domain.JobRun, key string) {
		t.Helper()
		key = testutil.ID("reach")
		pipeline = s.run(t, domain.PipelineStep{StepRef: "anchor", StepType: domain.PipelineStepTypeJob, JobID: s.jobIn(t, env)}, waitStep("wait", key))
		job = s.runningJob(t)
		s.jobWait(t, job, key)
		return pipeline, job, key
	}
	for _, tt := range []struct {
		name          string
		reach         domain.EventReach
		pipeline, job string
	}{
		{"PIPE-105 a sender of one environment reaches only its waits", domain.EventReach{EnvironmentID: env, Jobs: true, Pipelines: true}, "received", "waiting"},
		{"PIPE-105 a sender of another environment reaches neither", domain.EventReach{EnvironmentID: elsewhere, Jobs: true, Pipelines: true}, "waiting", "waiting"},
		{"PIPE-105 a sender that may not run pipelines reaches only the job run", domain.EventReach{AnyEnvironment: true, Jobs: true}, "waiting", "received"},
		{"PIPE-105 a sender that may not run jobs reaches only the pipeline", domain.EventReach{AnyEnvironment: true, Pipelines: true}, "received", "waiting"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pipeline, job, key := start(t)
			s.sendTo(t, key, `{}`, tt.reach)
			s.deliver(t)
			assert.Equal(t, tt.pipeline, s.waitRow(t, pipeline.ID, key).Wait)
			assert.Equal(t, tt.job, s.waitRow(t, job.ID, key).Wait)
		})
	}

	t.Run("PIPE-105 an event of another project reaches nothing", func(t *testing.T) {
		pipeline, job, key := start(t)
		other := testutil.ID("other-project")
		require.NoError(t, s.queries.CreateProject(context.Background(), &domain.Project{ID: other, OrgID: testutil.ID("other-org"), Name: "other"}))
		scope, err := store.NewProjectScope(other)
		require.NoError(t, err)
		require.NoError(t, s.queries.SendKeyEvent(context.Background(), scope, &domain.KeyEvent{
			EventKey: key, Reach: domain.EventReach{AnyEnvironment: true, Jobs: true, Pipelines: true},
		}))
		s.deliver(t)
		assert.Equal(t, "waiting", s.waitRow(t, pipeline.ID, key).Wait)
		assert.Equal(t, "waiting", s.waitRow(t, job.ID, key).Wait)
	})
}

// An event, a timeout and a cancel that race for one wait have one winner.
func TestConform_EventWaitHasOneWinner(t *testing.T) {
	ctx := context.Background()

	t.Run("DUR-083 a timeout that finds a stored event ends the wait with the event", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, waitStep("wait", "go"))
		s.send(t, "go", `{"n":1}`)
		_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() + interval '1 hour' WHERE kind = 'event_delivery'`)
		require.NoError(t, err)

		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))

		assert.Equal(t, waitRow{Wait: "received", Run: "completed", Payload: `{"n": 1}`}, s.waitRow(t, run.ID, "go"))
	})

	t.Run("DUR-083 an event for a wait that timed out changes nothing", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, waitStep("wait", "go"))
		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))
		s.send(t, "go", `{}`)
		s.deliver(t)
		assert.Equal(t, waitRow{Wait: "timed_out", Run: "failed"}, s.waitRow(t, run.ID, "go"))
	})

	t.Run("DUR-083 a cancel, a timeout and an event that race leave one end", func(t *testing.T) {
		s := newTimerStack(t)
		other := pipelines.NewTimerDriver(s.queries, s.callback, "", nil)
		ends := map[string]int{}
		for i := range 20 {
			key := fmt.Sprintf("race-%d", i)
			run := s.run(t, waitStep("wait", key), domain.PipelineStep{StepRef: "after", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"wait"}})
			s.send(t, key, `{}`)
			_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() - interval '1 millisecond' WHERE kind IN ('event_timeout', 'event_delivery')`)
			require.NoError(t, err)
			require.NoError(t, tick.ForEach(ctx, 3, "race", []func(context.Context) error{
				func(ctx context.Context) error { _, err := s.driver.FireDue(ctx); return err },
				func(ctx context.Context) error { _, err := other.FireDue(ctx); return err },
				func(ctx context.Context) error {
					_, err := s.cancelRuns(ctx, run.ID)
					return err
				},
			}, func(ctx context.Context, race func(context.Context) error) error { return race(ctx) }))
			s.deliver(t)

			row := s.waitRow(t, run.ID, key)
			ends[row.Wait]++
			started := s.countRows(t, `SELECT count(*) FROM runs c JOIN pipeline_step_runs p ON p.id = c.pipeline_step_run_id WHERE p.pipeline_run_id = $1`, run.ID)
			if row.Wait == "canceled" {
				assert.Equal(t, "canceled", row.Run)
				assert.Zero(t, started)
			} else {
				require.Equal(t, "received", row.Wait)
				assert.LessOrEqual(t, started, 1)
			}
		}
		t.Logf("ends: %v", ends)
	})
}

// A wait that opens while an event on its key is sent is either found by the delivery of the event,
// or finds the event itself.
func TestConform_EventSentWhileItsWaitOpens(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)

	t.Run("PIPE-105 a delivery waits for the transaction that opens a wait", func(t *testing.T) {
		job := s.runningJob(t)
		opened, release := make(chan struct{}), make(chan struct{})
		err := tick.ForEach(ctx, 2, "open and deliver", []func(context.Context) error{
			func(ctx context.Context) error {
				return store.WithTx(ctx, s.db.Pool, func(q *store.Queries) error {
					if err := q.UpdateRunStatus(ctx, job.ID, domain.RunStateRunning, domain.RunStateWaiting, nil); err != nil {
						return err
					}
					now := time.Now()
					err := q.CreateEventTrigger(ctx, &domain.EventTrigger{
						ID: uuid.Must(uuid.NewV7()).String(), EventKey: "opening", ProjectID: s.project, SourceType: domain.EventSourceJobRun,
						JobRunID: job.ID, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 600, RequestedAt: now,
						ExpiresAt: now.Add(10 * time.Minute), TriggerType: domain.TriggerTypeEvent,
					})
					close(opened)
					<-release
					return err
				})
			},
			func(ctx context.Context) error {
				<-opened
				event := &domain.KeyEvent{EventKey: "opening", Reach: domain.EventReach{AnyEnvironment: true, Jobs: true}}
				if err := s.queries.SendKeyEvent(ctx, s.scope(t), event); err != nil {
					return err
				}
				time.AfterFunc(200*time.Millisecond, func() { close(release) })
				_, err := s.driver.FireDue(ctx)
				return err
			},
		}, func(ctx context.Context, f func(context.Context) error) error { return f(ctx) })
		require.NoError(t, err)
		s.deliver(t)

		assert.Equal(t, "received", s.waitRow(t, job.ID, "opening").Wait)
		assert.Equal(t, "queued", s.waitRow(t, job.ID, "opening").Run)
	})

	t.Run("PIPE-105 a delivery holds no key while it waits for a run", func(t *testing.T) {
		job := s.runningJob(t)
		s.jobWait(t, job, "held")
		s.send(t, "held", `{}`)
		holder, err := s.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, job.ID)
		require.NoError(t, err)

		require.NoError(t, tick.ForEach(ctx, 2, "deliver and look", []func(context.Context) error{
			func(ctx context.Context) error { _, err := s.driver.FireDue(ctx); return err },
			func(ctx context.Context) error {
				defer func() { _ = holder.Rollback(ctx) }()
				for s.countRows(t, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) == 0 {
					time.Sleep(5 * time.Millisecond)
				}
				assert.Zero(t, s.countRows(t, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
					AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`))
				_, err := holder.Exec(ctx, `SET LOCAL lock_timeout = '500ms'`)
				require.NoError(t, err)
				_, err = holder.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('event-key:' || $1 || ':held', 0))`, s.project)
				return err
			},
		}, func(ctx context.Context, f func(context.Context) error) error { return f(ctx) }))
		s.deliver(t)
		assert.Equal(t, "received", s.waitRow(t, job.ID, "held").Wait)
	})
}

func TestConform_LongWaitHoldsNothing(t *testing.T) {
	s := newTimerStack(t)
	run := s.run(t, waitStep("wait", "quiet"), domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 86400})

	t.Run("DUR-083 a wait holds no lock and no transaction, only its row and its timer", func(t *testing.T) {
		assert.Equal(t, "waiting", s.waitRow(t, run.ID, "quiet").Wait)
		assert.Zero(t, s.countRows(t, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'`))
		assert.Len(t, s.timers(t)[store.TimerEventTimeout], 1)
		assert.Len(t, s.timers(t)[store.TimerSleep], 1)
	})
}
