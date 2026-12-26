//go:build integration

package pipelines_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

// stepTransitionSteps is how many steps of specs/steptransition may pass between two lines of a
// recording. Only transitions that overlap need one, because their order is not known.
const stepTransitionSteps = 1

func stepTransitionModel(config string) tracelog.Model {
	return tracelog.Model{
		Spec:   "../../specs/steptransition/StepTransition.tla",
		Config: "../../specs/steptransition/" + config + ".cfg",
		Hidden: stepTransitionSteps,
	}
}

// stepTransitionTrace records one pipeline run in the names of specs/steptransition: the job step a,
// then the sleep b and the event wait c, then the job step d, which needs all three. Every line is
// read from the committed rows.
type stepTransitionTrace struct {
	*timerStack

	t   *testing.T
	log tracelog.Log
	run *domain.PipelineRun
	// env is the environment of the pipeline, and lastJob the job of the step d.
	env, lastJob string
}

func newStepTransitionTrace(t *testing.T) *stepTransitionTrace {
	t.Helper()
	p := &stepTransitionTrace{timerStack: newTimerStack(t), t: t}
	p.env = p.environment(t, "e1")
	p.lastJob = p.jobIn(t, p.env)
	a, d := jobStep("a"), jobStep("d", "a", "b", "c")
	a.JobID, d.JobID = p.jobIn(t, p.env), p.lastJob
	c := waitStep("c", "go", "a")
	c.OnFailure = domain.Continue
	p.run = p.timerStack.run(t, a,
		domain.PipelineStep{StepRef: "b", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600, DependsOn: []string{"a"}}, c, d)
	p.see()
	return p
}

func (p *stepTransitionTrace) state() tracelog.State {
	p.t.Helper()
	ctx := p.t.Context()
	status, count, counted := map[string]any{}, map[string]any{}, map[string]any{}
	job, starts := map[string]any{}, map[string]any{"...": 0}
	rows, err := p.db.Pool.Query(ctx, `
		SELECT s.step_ref, s.status, s.started_at IS NOT NULL, s.deps_completed, s.advanced,
		       (SELECT count(*) FROM runs r WHERE r.pipeline_step_run_id = s.id),
		       COALESCE((SELECT r.state FROM runs r WHERE r.id = s.job_run_id), '')
		FROM pipeline_step_runs s WHERE s.pipeline_run_id = $1`, p.run.ID)
	require.NoError(p.t, err)
	defer rows.Close()
	for rows.Next() {
		var ref, state, jobState string
		var started, advanced bool
		var deps, runs int
		require.NoError(p.t, rows.Scan(&ref, &state, &started, &deps, &advanced, &runs, &jobState))
		switch {
		case domain.StepRunStatus(state).IsTerminal():
			status[ref] = "done"
		case started:
			status[ref] = "started"
		default:
			status[ref] = "blocked"
		}
		count[ref], counted[ref] = deps, advanced
		switch {
		case jobState == "":
			job[ref] = "none"
		case domain.RunStateName(jobState).IsFinal():
			job[ref] = "finished"
		default:
			job[ref] = "enqueued"
		}
		if ref == "a" || ref == "d" {
			starts[ref] = runs
		}
	}
	require.NoError(p.t, rows.Err())

	fails := map[string]any{"wake": map[string]any{"...": 0}, "advance": map[string]any{"...": 0}}
	timers := p.keys(`SELECT kind, subject_id, attempts FROM timers`, fails)
	dead := p.keys(`SELECT kind, subject_id, 0 FROM pipeline_dead_letters`, nil)

	// The environment of the event that ended the wait c. There is no other step that takes one.
	woken := "nobody"
	if p.countRows(p.t, `SELECT count(*) FROM run_waits WHERE pipeline_run_id = $1 AND matched_event_id IS NOT NULL`, p.run.ID) > 0 {
		woken = "e2"
		if p.countRows(p.t, `SELECT count(*) FROM run_waits w JOIN events e ON e.id = w.matched_event_id
			WHERE w.pipeline_run_id = $1 AND e.environment_id = $2`, p.run.ID, p.env) == 1 {
			woken = "e1"
		}
	}
	return tracelog.State{
		"status": status, "count": count, "counted": counted, "job": job, "starts": starts,
		"timers": timers, "dead": dead, "fails": fails, "wokenBy": woken,
	}
}

// keys reads rows of a kind, a subject and the attempts as the timer keys of the model. The end of the
// whole pipeline run has a timer too, which the model leaves out.
func (p *stepTransitionTrace) keys(query string, attempts map[string]any) []any {
	p.t.Helper()
	rows, err := p.db.Pool.Query(p.t.Context(), `
		SELECT CASE WHEN k.kind = 'step_advance' THEN 'advance' ELSE 'wake' END, s.step_ref, k.attempts
		FROM (`+query+`) AS k(kind, subject_id, attempts)
		LEFT JOIN run_waits w ON w.id = k.subject_id
		JOIN pipeline_step_runs s ON s.id::text = k.subject_id OR s.id = w.pipeline_step_run_id
		WHERE k.kind IN ('step_advance', 'sleep', 'event_timeout') AND s.pipeline_run_id = $1`, p.run.ID)
	require.NoError(p.t, err)
	defer rows.Close()
	found := []any{}
	for rows.Next() {
		var kind, ref string
		var failed int
		require.NoError(p.t, rows.Scan(&kind, &ref, &failed))
		found = append(found, []any{kind, ref})
		if attempts != nil {
			attempts[kind].(map[string]any)[ref] = failed
		}
	}
	require.NoError(p.t, rows.Err())
	return found
}

func (p *stepTransitionTrace) see() {
	p.t.Helper()
	p.log.See(p.state())
}

func (p *stepTransitionTrace) record(action string, params ...any) {
	p.t.Helper()
	state := p.state()
	require.NoError(p.t, p.log.Do(action, func() (tracelog.State, error) { return state, nil }, params...))
}

// finishJob runs the job run of the step to its end, as a worker commits it, and reports nothing.
func (p *stepTransitionTrace) finishJob(ref string) *domain.JobRun {
	p.t.Helper()
	ctx := p.t.Context()
	id := p.step(p.t, p.run.ID, ref).JobRunID
	require.NoError(p.t, p.queries.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(p.t, p.queries.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()}))
	ended, err := p.queries.GetRun(ctx, id)
	require.NoError(p.t, err)
	p.record("FinishJob", ref)
	return ended
}

// finish ends the job run of the step and reports it.
func (p *stepTransitionTrace) finish(ref string) {
	p.t.Helper()
	require.NoError(p.t, p.callback.OnJobRunTerminal(p.t.Context(), p.finishJob(ref)))
	p.record("Callback", ref)
}

// fireOne makes one timer due and fires it.
func (p *stepTransitionTrace) fireOne(kind store.TimerKind, action string, params ...any) {
	p.t.Helper()
	require.Equal(p.t, 1, p.fire(p.t, kind))
	p.record(action, params...)
}

// sendFrom sends the event of the step c from an environment and delivers it.
func (p *stepTransitionTrace) sendFrom(environmentID string) {
	p.t.Helper()
	p.sendTo(p.t, "go", `{}`, domain.EventReach{EnvironmentID: environmentID, Jobs: true, Pipelines: true})
	p.deliver(p.t)
}

// refuseWaits makes the database refuse every new wait until allow, so no step that waits can start.
func (p *stepTransitionTrace) refuseWaits() (allow func()) {
	p.t.Helper()
	allow = func() {
		_, err := p.db.Pool.Exec(context.WithoutCancel(p.t.Context()), `DROP FUNCTION IF EXISTS test_refuse_wait() CASCADE`)
		require.NoError(p.t, err)
	}
	p.t.Cleanup(allow)
	_, err := p.db.Pool.Exec(p.t.Context(), `
		CREATE FUNCTION test_refuse_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'wait refused'; END $$;
		CREATE TRIGGER test_refuse_wait BEFORE INSERT ON run_waits FOR EACH ROW EXECUTE FUNCTION test_refuse_wait()`)
	require.NoError(p.t, err)
	return allow
}

// retriesOfTheCode is the configuration with as many retries as the code makes, and the failures to
// use them up. Only a recording is checked against it.
func retriesOfTheCode(t *testing.T) tracelog.Model {
	t.Helper()
	model := stepTransitionModel("StepTransition")
	config, err := os.ReadFile(model.Config)
	require.NoError(t, err)
	changed := strings.NewReplacer("MaxRetries = 2", "MaxRetries = 10", "MaxFailures = 3", "MaxFailures = 12").Replace(string(config))
	require.Contains(t, changed, "MaxRetries = 10")
	require.Contains(t, changed, "MaxFailures = 12")
	model.Config = filepath.Join(t.TempDir(), "Retries.cfg")
	require.NoError(t, os.WriteFile(model.Config, []byte(changed), 0o600))
	return model
}

// TestConform_StepTransitionModel holds the end of a step, the start of its children, the timers and
// the repairs to specs/steptransition.
func TestConform_StepTransitionModel(t *testing.T) {
	t.Run("TOOL-303 an event of another environment, the event of its own, and a timeout that comes after it", func(t *testing.T) {
		p := newStepTransitionTrace(t)
		p.finish("a")
		p.sendFrom(p.environment(t, "e2"))
		p.see()
		p.sendFrom(p.env)
		p.record("EventArrives", "e1")
		p.fireOne(store.TimerEventTimeout, "FireWake", "c")
		p.fireOne(store.TimerSleep, "FireWake", "b")
		p.finish("d")
		tracelog.Conform(t, &p.log, stepTransitionModel("StepTransition"))
	})

	t.Run("TOOL-303 a process dies after a job run ended, and the timer moves the step before a slow report does", func(t *testing.T) {
		p := newStepTransitionTrace(t)
		ended := p.finishJob("a")
		p.fireOne(store.TimerStepAdvance, "FireAdvance", "a")
		require.NoError(t, p.callback.OnJobRunTerminal(t.Context(), ended))
		p.record("Callback", "a")
		// The same run with the first step counted twice for the last one.
		tracelog.Refused(t, p.log.WithLast(1, func(state tracelog.State) {
			state["count"] = map[string]any{"a": 0, "b": 1, "c": 1, "d": 2}
		}), stepTransitionModel("StepTransition"))

		p.fireOne(store.TimerEventTimeout, "FireWake", "c")
		p.fireOne(store.TimerSleep, "FireWake", "b")
		p.finishJob("d")
		p.record("CrashAll")
		p.fireOne(store.TimerStepAdvance, "FireAdvance", "d")
		tracelog.Conform(t, &p.log, stepTransitionModel("StepTransition"))
	})

	for round := range 5 {
		t.Run(fmt.Sprintf("TOOL-303 the report of a step and its timer run at the same time, round %d", round+1), func(t *testing.T) {
			p := newStepTransitionTrace(t)
			ended := p.finishJob("a")
			p.elapseAll(t, store.TimerStepAdvance)
			g := tasks.New(t)
			var reportErr, fireErr error
			g.Go(func() { reportErr = p.callback.OnJobRunTerminal(t.Context(), ended) })
			g.Go(func() { _, fireErr = p.driver.FireDue(t.Context()) })
			g.Wait()
			require.NoError(t, reportErr)
			require.NoError(t, fireErr)
			p.record("Callback", "a")
			tracelog.Conform(t, &p.log, stepTransitionModel("StepTransition"))
		})
	}

	t.Run("TOOL-303 both waits of a join end in one batch while its job run is refused, then in the next", func(t *testing.T) {
		p := newStepTransitionTrace(t)
		p.finish("a")
		p.sendFrom(p.env)
		p.record("EventArrives", "e1")
		allow := p.refuseRunsOf(t, p.lastJob)
		p.fireOne(store.TimerSleep, "FailTimer", []any{"wake", "b"})
		allow()
		require.Equal(t, 2, p.fire(t, store.TimerSleep, store.TimerEventTimeout))
		p.record("FireWake", "b")
		tracelog.Conform(t, &p.log, stepTransitionModel("StepTransition"))
	})

	t.Run("TOOL-303 a transition that keeps failing is a dead letter until it is replayed", func(t *testing.T) {
		p := newStepTransitionTrace(t)
		allow := p.refuseWaits()
		require.Error(t, p.callback.OnJobRunTerminal(t.Context(), p.finishJob("a")))
		p.record("FailCallback", "a")
		for range 11 {
			p.fireOne(store.TimerStepAdvance, "FailTimer", []any{"advance", "a"})
		}
		scheduled, err := p.queries.ScheduleStepRepairs(t.Context(), 0, 100)
		require.NoError(t, err)
		require.Zero(t, scheduled)
		p.see()
		letters := p.deadLetters(t)
		require.Len(t, letters, 1)
		allow()
		_, err = p.queries.ReplayPipelineDeadLetter(t.Context(), p.scope(t), letters[0].ID)
		require.NoError(t, err)
		p.record("Replay", []any{"advance", "a"})
		p.fireOne(store.TimerStepAdvance, "FireAdvance", "a")
		tracelog.Conform(t, &p.log, retriesOfTheCode(t))
	})

	t.Run("TOOL-303 the sweep reports a job run that ended without a timer", func(t *testing.T) {
		p := newStepTransitionTrace(t)
		// A write outside the store, which leaves no timer.
		p.completeRun(t, p.step(t, p.run.ID, "a").JobRunID)
		p.record("FinishJob", "a")
		p.record("CrashAll")
		scheduler.NewReaper(p.queries, time.Minute, time.Minute, time.Hour, time.Hour, false, p.callback).ReapOnce(t.Context())
		p.record("Callback", "a")
		tracelog.Conform(t, &p.log, stepTransitionModel("StepTransitionSweepOnly"))
		// A model without the sweep has nothing that moves the step.
		tracelog.Refused(t, &p.log, stepTransitionModel("StepTransitionBrokenNoSweep"))
	})
}
