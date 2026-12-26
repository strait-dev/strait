//go:build integration

package scheduler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// rejectedEvent is a trigger.rejected event as a consumer reads it.
type rejectedEvent struct {
	ProjectID     string
	AggregateType string
	AggregateID   string
	Payload       map[string]string
}

func (f trigCronFixture) rejections(t *testing.T, ctx context.Context) []rejectedEvent {
	t.Helper()
	rows, err := f.pool.Query(ctx, `
		SELECT project_id::text, aggregate_type, aggregate_id, payload
		FROM event_outbox WHERE topic = 'trigger.rejected' ORDER BY aggregate_id`)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (rejectedEvent, error) {
		var (
			e   rejectedEvent
			raw []byte
		)
		if err := row.Scan(&e.ProjectID, &e.AggregateType, &e.AggregateID, &raw); err != nil {
			return e, err
		}
		return e, json.Unmarshal(raw, &e.Payload)
	})
	require.NoError(t, err)
	return got
}

// scheduleRejection is the event a dropped fire of targetID at at publishes.
func (f trigCronFixture) scheduleRejection(targetType, targetID, reason string, at time.Time) rejectedEvent {
	key := cronFireKey(targetID, at)
	return rejectedEvent{
		ProjectID: f.job.ProjectID, AggregateType: "schedule_fire", AggregateID: key,
		Payload: map[string]string{
			"target_type": targetType, "target_id": targetID, "reason": reason, "fire_key": key,
		},
	}
}

func (f trigCronFixture) setSettings(t *testing.T, ctx context.Context, maxQueued int) {
	t.Helper()
	_, err := f.pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)
		ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = $2`, f.job.ProjectID, maxQueued)
	require.NoError(t, err)
}

// overLimitAtWrite refuses every run as it is written, which is where a usage
// limit is enforced.
type overLimitAtWrite struct{ CronQueue }

func (overLimitAtWrite) EnqueueInTx(context.Context, store.DBTX, *domain.JobRun) error {
	return overLimit()
}

func TestRUNS204_DroppedScheduleFireIsRecorded(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-204 a fire a job rate limit skips records trigger.rejected", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		limited := f.addJob(t, ctx, func(j *domain.Job) { j.RateLimitMax, j.RateLimitWindowSecs = 1, 60 })
		f.enqueue(t, ctx, limited)
		at := f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		require.Equal(t, 1, f.runsOf(t, ctx, f.job), "the other job fires")
		assert.Equal(t, []rejectedEvent{f.scheduleRejection("job", limited.ID, "rate_limit", at)}, f.rejections(t, ctx))
	})

	t.Run("RUNS-204 each fire a project quota skips records trigger.rejected", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		f.addJob(t, ctx, nil)
		f.addJob(t, ctx, nil)
		f.setSettings(t, ctx, 1)
		f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		require.Equal(t, 1, f.count(t, ctx, `SELECT count(*) FROM runs`))
		got := f.rejections(t, ctx)
		require.Len(t, got, 2)
		for _, e := range got {
			assert.Equal(t, "project_quota", e.Payload["reason"])
		}
	})

	t.Run("RUNS-204 a fire the overlap policy skips records trigger.rejected", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		f.setOverlapPolicy(t, ctx, domain.OverlapPolicySkip)
		f.enqueue(t, ctx, f.job)
		at := f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		require.Equal(t, 1, f.runsOf(t, ctx, f.job))
		assert.Equal(t, []rejectedEvent{f.scheduleRejection("job", f.job.ID, "overlap_skip", at)}, f.rejections(t, ctx))
	})

	t.Run("RUNS-204 a fire refused as its run is written records trigger.rejected once", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		at := f.makeAllDue(t, ctx)
		refusing := overLimitAtWrite{CronQueue: f.pq}

		fireDue(t, f.scheduler(ctx, refusing, time.Now()))
		_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1`, at)
		require.NoError(t, err)
		fireDue(t, f.scheduler(ctx, refusing, time.Now()))

		require.Zero(t, f.runsOf(t, ctx, f.job))
		assert.Equal(t, []rejectedEvent{f.scheduleRejection("job", f.job.ID, "usage_limit", at)}, f.rejections(t, ctx))
	})

	t.Run("RUNS-204 a fire that starts its run records nothing", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		require.Equal(t, 1, f.runsOf(t, ctx, f.job))
		assert.Empty(t, f.rejections(t, ctx))
	})
}

// Each limit a schedule fire is held to drops it with one event that names the limit.
func TestTRIG143_EachLimitRecordsTheFireItDrops(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, reason string
		// limit fills the limit of the project $1, whose one job has one queued run.
		limit []string
		// running claims that run.
		running bool
	}{
		{name: "queued runs", reason: "project_quota", limit: []string{
			`INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 1)
			 ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = 1`,
		}},
		{name: "executing runs", reason: "project_quota", running: true, limit: []string{
			`INSERT INTO project_settings (project_id, max_running_runs) VALUES ($1, 1)
			 ON CONFLICT (project_id) DO UPDATE SET max_running_runs = 1`,
		}},
		{name: "daily cost", reason: "limit_reached", limit: []string{
			`INSERT INTO project_settings (project_id) VALUES ($1) ON CONFLICT DO NOTHING`,
			`INSERT INTO cost_budgets (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
			 VALUES ($1, 'project', NULL, 'day', 5, 'block')`,
			`INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd)
			 VALUES ('cost', 'org', $1, current_date, 'http', 5)`,
		}},
		{name: "job rate", reason: "rate_limit", limit: []string{
			`UPDATE jobs SET rate_limit_max = 1, rate_limit_window_secs = 60 WHERE project_id = $1`,
		}},
	} {
		t.Run("TRIG-143 "+tc.name, func(t *testing.T) {
			f := newTrigCronFixture(t, ctx)
			f.enqueue(t, ctx, f.job)
			for _, statement := range tc.limit {
				_, err := f.pool.Exec(ctx, statement, f.job.ProjectID)
				require.NoError(t, err)
			}
			if tc.running {
				require.Eventually(t, func() bool {
					claimed, err := f.pq.DequeueN(ctx, 1)
					return err == nil && len(claimed) == 1 || f.pq.ForceTick(ctx, "http") != nil
				}, 5*time.Second, 20*time.Millisecond)
			}
			at := f.makeAllDue(t, ctx)

			fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

			require.Equal(t, 1, f.runsOf(t, ctx, f.job), "the fire starts no run")
			assert.Equal(t, []rejectedEvent{f.scheduleRejection("job", f.job.ID, tc.reason, at)}, f.rejections(t, ctx))
		})
	}
}

type refusingPipelineTrigger struct{ err error }

func (r refusingPipelineTrigger) TriggerLoadedPipeline(context.Context, *domain.Pipeline, string, json.RawMessage, string,
	[]domain.StepOverride, map[string]string,
) (*domain.PipelineRun, error) {
	return nil, r.err
}

func TestRUNS204_DroppedPipelineScheduleFireIsRecorded(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name   string
		reason string
		setup  func(t *testing.T, f trigCronFixture, wf *domain.Pipeline)
		err    error
	}{
		{
			name: "RUNS-204 a pipeline skipped while a run is active records trigger.rejected", reason: "overlap_skip",
			setup: func(t *testing.T, f trigCronFixture, wf *domain.Pipeline) {
				wf.CronOverlapPolicy = domain.OverlapPolicySkip
				require.NoError(t, f.st.CreatePipelineRun(ctx, &domain.PipelineRun{
					ID: uuid.Must(uuid.NewV7()).String(), PipelineID: wf.ID, ProjectID: wf.ProjectID,
					Status: domain.WfStatusRunning, TriggeredBy: domain.TriggerManual,
				}))
			},
		},
		{
			name: "RUNS-204 a pipeline at its run limit records trigger.rejected", reason: "run_limit",
			err: domain.ErrPipelineRunLimit,
		},
		{
			name: "RUNS-204 a pipeline refused by a usage limit records trigger.rejected", reason: "usage_limit",
			err: overLimit(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTrigCronFixture(t, ctx)
			wf := f.cronPipeline(t, ctx)
			if tc.setup != nil {
				tc.setup(t, f, wf)
			}
			at := time.Now().UTC().Truncate(time.Minute)
			cs := NewCronScheduler(store.NewWithContextRouting(f.pool), f.pq, refusingPipelineTrigger{err: tc.err})
			cs.now = fixedClock(at)

			cs.triggerPipeline(ctx, *wf)
			cs.triggerPipeline(ctx, *wf)

			assert.Equal(t, []rejectedEvent{f.scheduleRejection("pipeline", wf.ID, tc.reason, at)}, f.rejections(t, ctx))
		})
	}
}

func TestRUNS204_DroppedDebounceTriggerIsRecorded(t *testing.T) {
	ctx := context.Background()

	pend := func(t *testing.T, f trigCronFixture) *domain.DebouncePending {
		t.Helper()
		d := &domain.DebouncePending{
			JobID: f.job.ID, ProjectID: f.job.ProjectID, DebounceKey: "k", Payload: json.RawMessage(`{}`),
			TriggeredBy: "api", FireAt: time.Now().UTC().Add(-time.Second),
		}
		require.NoError(t, f.st.UpsertDebouncePending(ctx, d))
		return d
	}
	poll := func(f trigCronFixture, q queue.Queue) {
		NewDebouncePoller(store.NewWithContextRouting(f.pool), q, time.Minute).poll(ctx)
	}
	pendingRows := func(t *testing.T, f trigCronFixture) int {
		t.Helper()
		return f.count(t, ctx, `SELECT count(*) FROM debounce_pending`)
	}
	rejection := func(f trigCronFixture, d *domain.DebouncePending, reason string) []rejectedEvent {
		return []rejectedEvent{{
			ProjectID: f.job.ProjectID, AggregateType: "debounce_trigger", AggregateID: d.ID,
			Payload: map[string]string{
				"target_type": "job", "target_id": f.job.ID, "reason": reason, "pending_id": d.ID,
			},
		}}
	}

	for _, tc := range []struct{ name, change, reason string }{
		{name: "RUNS-204 a debounce of a paused job records trigger.rejected", change: `paused = true`, reason: "job_paused"},
		{name: "RUNS-204 a debounce of a disabled job records trigger.rejected", change: `enabled = false`, reason: "job_disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTrigCronFixture(t, ctx)
			d := pend(t, f)
			_, err := f.pool.Exec(ctx, `UPDATE jobs SET `+tc.change+` WHERE id = $1`, f.job.ID)
			require.NoError(t, err)

			poll(f, f.pq)

			require.Zero(t, pendingRows(t, f))
			assert.Equal(t, rejection(f, d, tc.reason), f.rejections(t, ctx))
		})
	}

	t.Run("RUNS-204 a debounce a usage limit drops records trigger.rejected", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		d := pend(t, f)

		poll(f, overLimitAtWrite{CronQueue: f.pq})

		require.Zero(t, pendingRows(t, f))
		assert.Equal(t, rejection(f, d, "usage_limit"), f.rejections(t, ctx))
	})

	t.Run("RUNS-204 a debounce that is rescheduled is not a drop", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		f.setSettings(t, ctx, 1)
		f.enqueue(t, ctx, f.job)
		pend(t, f)

		poll(f, f.pq)

		require.Equal(t, 1, pendingRows(t, f))
		assert.Empty(t, f.rejections(t, ctx))
	})

	t.Run("RUNS-204 a debounce that starts its run records nothing", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		pend(t, f)

		poll(f, f.pq)

		require.Equal(t, 1, f.runsOf(t, ctx, f.job))
		assert.Empty(t, f.rejections(t, ctx))
	})
}
