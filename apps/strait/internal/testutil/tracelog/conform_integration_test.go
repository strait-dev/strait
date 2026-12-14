//go:build integration && longtest

package tracelog_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

// stepWait is one pipeline step that waits for an event, as specs/step-wait-send
// models it.
type stepWait struct {
	db                          *testutil.TestDB
	q                           *store.Queries
	callback                    *pipelines.StepCallback
	scope                       store.ProjectScope
	runID, stepRunID, triggerID string
}

func newStepWait(t *testing.T, db *testutil.TestDB) *stepWait {
	t.Helper()
	ctx := t.Context()
	q := store.New(db.Pool)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(uuid.NewString())})
	pipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &job.ProjectID})
	step := testutil.MustCreatePipelineStep(t, ctx, q, pipeline.ID, &testutil.PipelineStepOpts{JobID: &job.ID})
	run := testutil.MustCreatePipelineRun(t, ctx, q, pipeline.ID,
		&testutil.PipelineRunOpts{ProjectID: &job.ProjectID, Status: new(domain.WfStatusRunning)})
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, step.ID,
		&testutil.PipelineStepRunOpts{Status: new(domain.StepWaiting)})
	w := &stepWait{
		db: db, q: q, callback: pipelines.NewStepCallback(q, nil, nil),
		scope: testutil.AccessProjectScope(job.ProjectID),
		runID: run.ID, stepRunID: stepRun.ID, triggerID: uuid.Must(uuid.NewV7()).String(),
	}
	require.NoError(t, q.CreateEventTrigger(ctx, &domain.EventTrigger{
		ID:                w.triggerID,
		EventKey:          "step:" + stepRun.ID,
		ProjectID:         job.ProjectID,
		SourceType:        domain.EventSourcePipelineStep,
		PipelineRunID:     run.ID,
		PipelineStepRunID: stepRun.ID,
		Status:            domain.EventTriggerStatusWaiting,
		TimeoutSecs:       300,
		RequestedAt:       time.Now(),
		ExpiresAt:         time.Now().Add(5 * time.Minute),
	}))
	return w
}

// state reads the three rows the model has a variable for.
func (w *stepWait) state(ctx context.Context) (tracelog.State, error) {
	var run, step, wait string
	err := w.db.Pool.QueryRow(ctx, `
		SELECT r.status, s.status, t.status
		FROM pipeline_runs r
		JOIN pipeline_step_runs s ON s.pipeline_run_id = r.id
		JOIN run_waits t ON t.pipeline_step_run_id = s.id
		WHERE r.id = $1`, w.runID).Scan(&run, &step, &wait)
	return tracelog.State{"pipeline": run, "step": step, "wait": wait}, err
}

var errNotReceived = errors.New("the wait took no event")

// send stores an event and delivers it to the wait, as a batch of the timer leader does under the
// lock of the run. The pipeline does not advance, which the model leaves out too.
func (w *stepWait) send(ctx context.Context) error {
	event := &domain.KeyEvent{
		EventKey: "step:" + w.stepRunID, Payload: json.RawMessage(`{}`), SentBy: "test",
		Reach: domain.EventReach{AnyEnvironment: true, Pipelines: true},
	}
	if err := w.q.SendKeyEvent(ctx, w.scope, event); err != nil {
		return err
	}
	return w.q.WithTxQueries(ctx, func(q *store.Queries) error {
		if err := q.LockRunOfEventWait(ctx, w.triggerID); err != nil {
			return err
		}
		found, err := q.ListEventCandidates(ctx, []string{w.triggerID}, []string{event.ID}, 1, nil)
		if err != nil {
			return err
		}
		if len(found) == 0 {
			return errNotReceived
		}
		_, err = q.ReceiveEvents(ctx, []store.EventMatch{{WaitID: w.triggerID, EventID: event.ID}})
		return err
	})
}

func (w *stepWait) cancel(ctx context.Context) error {
	_, err := w.callback.EndRuns(ctx, w.scope, []string{w.runID}, domain.PipelineRunEnd{
		Status: domain.WfStatusCanceled, Error: "canceled by user",
	})
	return err
}

// The run and its steps and waits end in one transaction, which the model splits
// into CancelRun and CancelRest.
var stepWaitSend = tracelog.Model{Spec: "../../../specs/step-wait-send/StepWaitSend.tla", Hidden: 1}

// TestConform_StepWaitSend holds the event send and the cancel of a pipeline run
// to the model of both.
func TestConform_StepWaitSend(t *testing.T) {
	t.Parallel()
	db, err := testutil.SetupTestDB(context.Background(), "../../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	do := func(t *testing.T, l *tracelog.Log, w *stepWait, action string, call func(context.Context) error) {
		t.Helper()
		require.NoError(t, l.Do(action, func() (tracelog.State, error) {
			if err := call(t.Context()); err != nil {
				return nil, err
			}
			return w.state(t.Context())
		}))
	}
	see := func(t *testing.T, l *tracelog.Log, w *stepWait) {
		t.Helper()
		state, err := w.state(t.Context())
		require.NoError(t, err)
		l.See(state)
	}

	t.Run("SPECS-032 a send and then a cancel", func(t *testing.T) {
		t.Parallel()
		var l tracelog.Log
		w := newStepWait(t, db)
		see(t, &l, w)
		do(t, &l, w, "Send", w.send)
		do(t, &l, w, "CancelRun", w.cancel)
		tracelog.Conform(t, &l, stepWaitSend)
	})

	t.Run("SPECS-032 a cancel and then a send, which changes nothing", func(t *testing.T) {
		t.Parallel()
		var l tracelog.Log
		w := newStepWait(t, db)
		see(t, &l, w)
		do(t, &l, w, "CancelRest", w.cancel)
		require.ErrorIs(t, w.send(t.Context()), errNotReceived)
		see(t, &l, w)
		tracelog.Conform(t, &l, stepWaitSend)
	})

	t.Run("SPECS-032 a send and a cancel at the same time", func(t *testing.T) {
		t.Parallel()
		// The order of the two commits is not known here, so the log holds the
		// state before and after, and the checker looks for an order.
		race := stepWaitSend
		race.Hidden = 3
		for range 20 {
			var l tracelog.Log
			w := newStepWait(t, db)
			see(t, &l, w)
			var sendErr, cancelErr error
			g := tasks.New(t)
			g.Go(func() { sendErr = w.send(t.Context()) })
			g.Go(func() { cancelErr = w.cancel(t.Context()) })
			g.Wait()
			require.NoError(t, cancelErr)
			state, err := w.state(t.Context())
			require.NoError(t, err)
			state["sender"] = "done"
			if sendErr != nil {
				require.ErrorIs(t, sendErr, errNotReceived)
				state["sender"] = "idle"
			}
			l.See(state)
			tracelog.Conform(t, &l, race)
		}
	})

	// A run the model refuses, made by writing the rows as a send without the
	// check of its run would.
	t.Run("SPECS-032 an event received for a canceled run is refused", func(t *testing.T) {
		t.Parallel()
		var l tracelog.Log
		w := newStepWait(t, db)
		see(t, &l, w)
		do(t, &l, w, "CancelRest", w.cancel)
		do(t, &l, w, "Send", func(ctx context.Context) error {
			_, err := db.Pool.Exec(ctx, `UPDATE run_waits SET status = 'received' WHERE id = $1`, w.triggerID)
			return err
		})
		o := &failure{TB: t}
		tracelog.Conform(o, &l, stepWaitSend)
		assert.Contains(t, o.said, tracelog.ErrNotAllowed.Error())
	})
}

// failure keeps the failure Conform reports instead of failing the test.
type failure struct {
	testing.TB

	said string
}

func (f *failure) Errorf(_ string, args ...any) {
	for _, arg := range args {
		if err, ok := arg.(error); ok {
			f.said = err.Error()
		}
	}
}
