//go:build integration

package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// chargedOnce is the books of a run charged the flat HTTP cost, and uncharged those of a run
// that owes nothing.
var (
	chargedOnce = costBooks{Ledger: 1, Daily: domain.HTTPRunCostMicroUSD}
	uncharged   = costBooks{}
)

// chargeFixture drives runs of one job of one project along the moves a deployment makes.
type chargeFixture struct {
	q   *store.Queries
	job *domain.Job
}

func newChargeFixture(t *testing.T, ctx context.Context) chargeFixture {
	t.Helper()
	mustClean(t, ctx)
	q := mustStore(t)
	return chargeFixture{q: q, job: mustCreateJob(t, ctx, q, testutil.ID("project-charge"))}
}

func (f chargeFixture) books(t *testing.T, ctx context.Context, run *domain.JobRun) costBooks {
	t.Helper()
	return readCostBooks(t, ctx, run.ID, f.job.ProjectID)
}

func (f chargeFixture) move(t *testing.T, ctx context.Context, run *domain.JobRun, from, to domain.RunStateName, fields map[string]any) {
	t.Helper()
	require.NoError(t, f.q.UpdateRunStatus(ctx, run.ID, from, to, fields))
}

// queued is a run that was never claimed.
func (f chargeFixture) queued(t *testing.T, ctx context.Context, opts ...func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := baseRun(f.job, newID())
	for _, opt := range opts {
		opt(run)
	}
	require.NoError(t, f.q.CreateRun(ctx, run))
	return run
}

// unsent is a run a claim moved into running, which has sent nothing yet.
func (f chargeFixture) unsent(t *testing.T, ctx context.Context, opts ...func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := f.queued(t, ctx, opts...)
	f.move(t, ctx, run, domain.RunStateQueued, domain.RunStateRunning, nil)
	return run
}

// send records the call of the run's claim, as the executor does right before it.
func (f chargeFixture) send(t *testing.T, ctx context.Context, run *domain.JobRun, via store.CallVia) {
	t.Helper()
	recorded, err := f.q.RecordCallSent(ctx, scopedProject(f.job.ProjectID), run.ID, 1, via)
	require.NoError(t, err)
	require.True(t, recorded)
}

// claimed is a running run whose claim made its call.
func (f chargeFixture) claimed(t *testing.T, ctx context.Context, opts ...func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := f.unsent(t, ctx, opts...)
	f.send(t, ctx, run, store.CallPrimary)
	return run
}

// retrying is a run whose first call failed and that waits for its second.
func (f chargeFixture) retrying(t *testing.T, ctx context.Context, opts ...func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	run := f.claimed(t, ctx, opts...)
	f.move(t, ctx, run, domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2, "started_at": nil})
	return run
}

// reached returns a run in state that made a call, or, with called false, one that made none.
// It returns nil for a pair no run can be in.
func (f chargeFixture) reached(t *testing.T, ctx context.Context, state domain.RunStateName, called bool, opts ...func(*domain.JobRun)) *domain.JobRun {
	t.Helper()
	switch {
	case state == domain.RunStateScheduled && !called:
		return f.queued(t, ctx, append(slices.Clone(opts), func(run *domain.JobRun) {
			at := time.Now().Add(time.Hour)
			run.Status, run.ScheduledAt = domain.RunStateScheduled, &at
		})...)
	case state == domain.RunStateQueued && !called:
		return f.queued(t, ctx, opts...)
	case state == domain.RunStateQueued:
		return f.retrying(t, ctx, opts...)
	case state == domain.RunStateRunning && called:
		return f.claimed(t, ctx, opts...)
	case state == domain.RunStateRunning:
		return f.unsent(t, ctx, opts...)
	case state == domain.RunStateWaiting:
		claim := f.unsent
		if called {
			claim = f.claimed
		}
		run := claim(t, ctx, opts...)
		var fields map[string]any
		if !called {
			// A snooze: the run waits for its wake time and its claim made no call.
			fields = map[string]any{"next_retry_at": time.Now().Add(time.Hour), "started_at": nil}
		}
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStateWaiting, fields)
		return run
	case state == domain.RunStatePaused:
		claim := f.unsent
		if called {
			claim = f.claimed
		}
		run := claim(t, ctx, opts...)
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)
		if !called {
			// A cost budget held the claim before its call.
			require.NoError(t, f.q.RecordUncalledClaim(ctx, scopedProject(f.job.ProjectID), run.ID))
		}
		return run
	default:
		return nil
	}
}

// runFieldsOf is what a batch writes for the fields UpdateRunStatus takes, for a case that makes the same move
// both ways.
func runFieldsOf(fields map[string]any) (f store.RunFields) {
	if attempt, ok := fields["attempt"].(int); ok {
		f.Attempt = store.WriteValue(attempt)
	}
	if text, ok := fields["error"].(string); ok {
		f.Error = store.WriteValue(text)
	}
	f.FailureReason, _ = fields["failure_reason"].(domain.FailureReason)
	for name, field := range map[string]*store.FieldWrite[*time.Time]{
		"started_at": &f.StartedAt, "finished_at": &f.FinishedAt, "next_retry_at": &f.NextRetryAt,
	} {
		if value, ok := fields[name]; ok {
			at, isTime := value.(time.Time)
			*field = store.ClearTime()
			if isTime {
				*field = store.WriteTime(at)
			}
		}
	}
	return f
}

// singleMovers are the two ways one run is ended by the mover that names it.
func (f chargeFixture) singleMovers() map[string]func(context.Context, *domain.JobRun, domain.RunStateName, domain.RunStateName, map[string]any) error {
	return map[string]func(context.Context, *domain.JobRun, domain.RunStateName, domain.RunStateName, map[string]any) error{
		"single move": func(ctx context.Context, run *domain.JobRun, from, to domain.RunStateName, fields map[string]any) error {
			return f.q.UpdateRunStatus(ctx, run.ID, from, to, fields)
		},
		"batch move": func(ctx context.Context, run *domain.JobRun, from, to domain.RunStateName, fields map[string]any) error {
			results, err := f.q.MoveRuns(ctx, []store.RunMove{{RunID: run.ID, From: from, To: to, Fields: runFieldsOf(fields)}})
			if err != nil {
				return err
			}
			return results[0]
		},
	}
}

// TestRUNS146_EveryFinalMoveHasACostDecision lists every move of the move table into a final
// state. A run that made a call is charged once when it ends, one that made none is not. A new
// final move fails the test until it is listed here with its decision.
func TestRUNS146_EveryFinalMoveHasACostDecision(t *testing.T) {
	ctx := context.Background()

	const (
		charged = true
		free    = false
		// none marks a case no run can be in.
		none = "none"
	)
	type decision any
	moves := []struct {
		from, to domain.RunStateName
		// afterCall and withoutCall say whether the move charges a run that made a call, and
		// one that made none.
		afterCall, withoutCall decision
	}{
		{domain.RunStateScheduled, domain.RunStateCanceled, none, free},
		{domain.RunStateScheduled, domain.RunStateExpired, none, free},
		{domain.RunStateQueued, domain.RunStateCanceled, charged, free},
		{domain.RunStateQueued, domain.RunStateExpired, charged, free},
		{domain.RunStateQueued, domain.RunStateTimedOut, charged, free},
		{domain.RunStateRunning, domain.RunStateCompleted, charged, none},
		{domain.RunStateRunning, domain.RunStateFailed, charged, free},
		{domain.RunStateRunning, domain.RunStateTimedOut, charged, free},
		{domain.RunStateRunning, domain.RunStateCanceled, charged, free},
		{domain.RunStateRunning, domain.RunStateDeadLetter, charged, free},
		{domain.RunStateWaiting, domain.RunStateTimedOut, charged, free},
		{domain.RunStateWaiting, domain.RunStateCanceled, charged, free},
		{domain.RunStatePaused, domain.RunStateTimedOut, charged, free},
		{domain.RunStatePaused, domain.RunStateCanceled, charged, free},
	}

	var legal, listed []stateMove
	for _, from := range domain.RunStates() {
		for _, to := range domain.NextRunStates(from) {
			if to.IsFinal() {
				legal = append(legal, stateMove{from, to})
			}
		}
	}
	for _, m := range moves {
		listed = append(listed, stateMove{m.from, m.to})
	}
	require.ElementsMatch(t, legal, listed, "every move into a final state needs a cost decision here")

	for _, m := range moves {
		for _, c := range []struct {
			name   string
			called bool
			want   decision
		}{{"after a call", true, m.afterCall}, {"without a call", false, m.withoutCall}} {
			if c.want == none {
				continue
			}
			for mover := range (chargeFixture{}).singleMovers() {
				t.Run("RUNS-146 "+string(m.from)+" to "+string(m.to)+" "+c.name+" by a "+mover, func(t *testing.T) {
					f := newChargeFixture(t, ctx)
					run := f.reached(t, ctx, m.from, c.called)
					require.NotNil(t, run)
					want := uncharged
					if c.want == charged {
						want = chargedOnce
					}

					require.NoError(t, f.singleMovers()[mover](ctx, run, m.from, m.to, moveFields(m.to)))

					assert.Equal(t, want, f.books(t, ctx, run))
					require.NoError(t, f.singleMovers()[mover](ctx, run, m.from, m.to, moveFields(m.to)),
						"a repeat of the move succeeds")
					assert.Equal(t, want, f.books(t, ctx, run), "a repeat charges nothing more")
				})
			}
		}
	}
}

// TestRUNS146_SetCancelsChargeTheRunsThatMadeACall covers every statement that cancels the runs
// it selects itself.
func TestRUNS146_SetCancelsChargeTheRunsThatMadeACall(t *testing.T) {
	ctx := context.Background()

	cancels := []struct {
		name string
		// states are the states a run the statement selects can be in.
		states []domain.RunStateName
		// parented makes the run the child of another, and stepped the run of a pipeline step.
		parented, stepped bool
		cancel            func(ctx context.Context, f chargeFixture, run *domain.JobRun, parentID, pipelineRunID string) error
	}{
		{name: "BulkCancelRuns", cancel: func(ctx context.Context, f chargeFixture, run *domain.JobRun, _, _ string) error {
			_, err := f.q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
			return err
		}},
		{name: "BulkCancelRunsScoped", cancel: func(ctx context.Context, f chargeFixture, run *domain.JobRun, _, _ string) error {
			_, err := f.q.BulkCancelRunsScoped(ctx, scopedProject(f.job.ProjectID), []string{run.ID}, time.Now(), "stop")
			return err
		}},
		{name: "CancelActiveRunsForJob", cancel: func(ctx context.Context, f chargeFixture, _ *domain.JobRun, _, _ string) error {
			_, err := f.q.CancelActiveRunsForJob(ctx, f.job.ID, "stop")
			return err
		}},
		{name: "CancelDescendantsOfRunsScoped", parented: true, cancel: func(ctx context.Context, f chargeFixture, _ *domain.JobRun, parentID, _ string) error {
			_, err := f.q.CancelDescendantsOfRunsScoped(ctx, scopedProject(f.job.ProjectID), []string{parentID}, time.Now(), "stop")
			return err
		}},
		{name: "CancelDescendantsOfRuns", parented: true, cancel: func(ctx context.Context, f chargeFixture, _ *domain.JobRun, parentID, _ string) error {
			_, err := f.q.CancelDescendantsOfRuns(ctx, []string{parentID}, time.Now(), "stop")
			return err
		}},
		{name: "CancelJobRunsByPipelineRun", stepped: true, cancel: func(ctx context.Context, f chargeFixture, _ *domain.JobRun, _, pipelineRunID string) error {
			_, err := f.q.CancelJobRunsByPipelineRun(ctx, pipelineRunID, time.Now(), "stop")
			return err
		}},
		{
			name: "BulkCancelByFilterScoped", states: []domain.RunStateName{domain.RunStateScheduled, domain.RunStateQueued},
			cancel: func(ctx context.Context, f chargeFixture, _ *domain.JobRun, _, _ string) error {
				_, err := f.q.BulkCancelByFilterScoped(ctx, scopedProject(f.job.ProjectID),
					store.BulkCancelFilter{JobID: f.job.ID}, time.Now(), "stop")
				return err
			},
		},
	}

	for _, tc := range cancels {
		states := tc.states
		if states == nil {
			states = []domain.RunStateName{
				domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning,
				domain.RunStateWaiting, domain.RunStatePaused,
			}
		}
		for _, state := range states {
			for _, called := range []bool{true, false} {
				name := "without a call"
				if called {
					name = "after a call"
				}
				t.Run("RUNS-146 "+tc.name+" of a "+string(state)+" run "+name, func(t *testing.T) {
					f := newChargeFixture(t, ctx)
					var opts []func(*domain.JobRun)
					var parentID, pipelineRunID string
					if tc.parented {
						parent := f.queued(t, ctx)
						parentID = parent.ID
						opts = append(opts, func(run *domain.JobRun) { run.ParentRunID = parentID })
					}
					run := f.reached(t, ctx, state, called, opts...)
					if run == nil {
						t.Skip("no run can be in this state")
					}
					if tc.stepped {
						pipelineRunID = linkToPipelineRun(t, ctx, f, run)
					}
					want := uncharged
					if called {
						want = chargedOnce
					}

					require.NoError(t, tc.cancel(ctx, f, run, parentID, pipelineRunID))
					stored, err := f.q.GetRun(ctx, run.ID)
					require.NoError(t, err)
					require.Equal(t, domain.RunStateCanceled, stored.Status)

					assert.Equal(t, want, f.books(t, ctx, run))
					require.NoError(t, tc.cancel(ctx, f, run, parentID, pipelineRunID))
					assert.Equal(t, want, f.books(t, ctx, run), "a second cancel charges nothing more")
				})
			}
		}
	}
}

func linkToPipelineRun(t *testing.T, ctx context.Context, f chargeFixture, run *domain.JobRun) string {
	t.Helper()
	pipeline := testutil.MustCreatePipeline(t, ctx, f.q, &testutil.PipelineOpts{ProjectID: &f.job.ProjectID})
	step := testutil.MustCreatePipelineStep(t, ctx, f.q, pipeline.ID, &testutil.PipelineStepOpts{JobID: &f.job.ID})
	pipelineRun := testutil.MustCreatePipelineRun(t, ctx, f.q, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &f.job.ProjectID})
	testutil.MustCreatePipelineStepRun(t, ctx, f.q, pipelineRun.ID, step.ID, &testutil.PipelineStepRunOpts{JobRunID: &run.ID})
	return pipelineRun.ID
}

// TestRUNS146_TheRecordedCallDecidesTheCharge covers endings whose state and failure reason say
// nothing about whether a call went out: only the record of the call does.
func TestRUNS146_TheRecordedCallDecidesTheCharge(t *testing.T) {
	ctx := context.Background()

	systemError := map[string]any{"failure_reason": domain.FailureReasonSystemError}
	refused := map[string]any{"failure_reason": domain.FailureReasonNonRetryable}

	withdraw := func(t *testing.T, f chargeFixture, run *domain.JobRun, claim int64, via store.CallVia) {
		t.Helper()
		require.NoError(t, f.q.WithdrawCall(ctx, scopedProject(f.job.ProjectID), run.ID, claim, via))
	}

	for mover := range (chargeFixture{}).singleMovers() {
		for _, tc := range []struct {
			name   string
			run    func(t *testing.T, f chargeFixture) *domain.JobRun
			fields map[string]any
			want   costBooks
		}{
			{
				name: "RUNS-301 a platform failure after the call went out is charged",
				run:  func(t *testing.T, f chargeFixture) *domain.JobRun { return f.claimed(t, ctx) }, fields: systemError, want: chargedOnce,
			},
			{
				name: "RUNS-141 a platform failure before any call is not charged",
				run:  func(t *testing.T, f chargeFixture) *domain.JobRun { return f.unsent(t, ctx) }, fields: systemError, want: uncharged,
			},
			{
				name: "RUNS-141 a platform failure after a call that failed charges that call",
				run: func(t *testing.T, f chargeFixture) *domain.JobRun {
					run := f.retrying(t, ctx)
					f.move(t, ctx, run, domain.RunStateQueued, domain.RunStateRunning, nil)
					return run
				}, fields: systemError, want: chargedOnce,
			},
			{
				name: "RUNS-146 a run refused before its call is not charged",
				run:  func(t *testing.T, f chargeFixture) *domain.JobRun { return f.unsent(t, ctx) }, fields: refused, want: uncharged,
			},
			{
				name: "RUNS-300 a withdrawn call is not charged",
				run: func(t *testing.T, f chargeFixture) *domain.JobRun {
					run := f.claimed(t, ctx)
					withdraw(t, f, run, 1, store.CallPrimary)
					return run
				}, fields: refused, want: uncharged,
			},
			{
				name: "RUNS-300 withdrawing a refused fallback keeps the primary call",
				run: func(t *testing.T, f chargeFixture) *domain.JobRun {
					run := f.claimed(t, ctx)
					f.send(t, ctx, run, store.CallFallback)
					withdraw(t, f, run, 1, store.CallFallback)
					return run
				}, fields: refused, want: chargedOnce,
			},
			{
				name: "RUNS-300 a later claim cannot withdraw the call of an earlier one",
				run: func(t *testing.T, f chargeFixture) *domain.JobRun {
					run := f.claimed(t, ctx)
					withdraw(t, f, run, 2, store.CallPrimary)
					return run
				}, fields: refused, want: chargedOnce,
			},
			{
				name: "RUNS-146 a run refused when it resumes a call it had made is charged",
				run: func(t *testing.T, f chargeFixture) *domain.JobRun {
					run := f.claimed(t, ctx)
					f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)
					f.move(t, ctx, run, domain.RunStatePaused, domain.RunStateQueued, map[string]any{"started_at": nil})
					f.move(t, ctx, run, domain.RunStateQueued, domain.RunStateRunning, nil)
					return run
				}, fields: refused, want: chargedOnce,
			},
		} {
			t.Run(tc.name+" by a "+mover, func(t *testing.T) {
				f := newChargeFixture(t, ctx)
				run := tc.run(t, f)

				require.NoError(t, f.singleMovers()[mover](ctx, run, domain.RunStateRunning, domain.RunStateDeadLetter, tc.fields))

				assert.Equal(t, tc.want, f.books(t, ctx, run))
			})
		}
	}
}

// TestRUNS302_AWorkerAssignmentIsTheCall pins that recording a task assignment records the call, in
// one statement with the cancel check.
func TestRUNS302_AWorkerAssignmentIsTheCall(t *testing.T) {
	ctx := context.Background()
	asWorker := func(run *domain.JobRun) { run.ExecutionMode = domain.ExecutionModeWorker }
	task := func(f chargeFixture, run *domain.JobRun) *domain.WorkerTask {
		require.NoError(t, f.q.RegisterWorker(ctx, &domain.Worker{
			ID: "worker-1", ProjectID: f.job.ProjectID, QueueName: "default", Status: domain.WorkerStatusActive,
		}))
		return &domain.WorkerTask{
			ID: newID(), WorkerID: "worker-1", RunID: run.ID, ProjectID: f.job.ProjectID, Attempt: 1,
			Status: domain.WorkerTaskStatusAssigned,
		}
	}
	cancel := func(t *testing.T, f chargeFixture, run *domain.JobRun) {
		t.Helper()
		_, err := f.q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
		require.NoError(t, err)
	}

	t.Run("RUNS-302 a run canceled after its assignment is charged", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.unsent(t, ctx, asWorker)
		require.NoError(t, f.q.CreateWorkerTask(ctx, task(f, run)))

		cancel(t, f, run)

		assert.Equal(t, 1, f.books(t, ctx, run).Ledger)
	})

	t.Run("RUNS-302 a run canceled before its assignment is not charged", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.unsent(t, ctx, asWorker)
		cancel(t, f, run)

		require.ErrorIs(t, f.q.CreateWorkerTask(ctx, task(f, run)), domain.ErrRunCanceled)

		assert.Equal(t, uncharged, f.books(t, ctx, run))
	})

	t.Run("RUNS-302 an assignment that never reached the worker is not charged", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.unsent(t, ctx, asWorker)
		require.NoError(t, f.q.CreateWorkerTask(ctx, task(f, run)))
		require.NoError(t, f.q.WithdrawCall(ctx, scopedProject(f.job.ProjectID), run.ID, 1, store.CallWorker))

		cancel(t, f, run)

		assert.Equal(t, uncharged, f.books(t, ctx, run))
	})
}

// TestRUNS146_ChargeUnderABudget pins that a run a budget applies to is left to the recorder,
// whatever ends it.
func TestRUNS146_ChargeUnderABudget(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-146 a canceled run under a budget owes its cost once", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		budgetProject(t, ctx, f.q, f.job.ProjectID)
		run := f.claimed(t, ctx)

		_, err := f.q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
		require.NoError(t, err)

		assert.Equal(t, costBooks{Owed: 1}, f.books(t, ctx, run))
	})

	t.Run("RUNS-146 a worker run is charged at the worker rate", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.claimed(t, ctx, func(run *domain.JobRun) { run.ExecutionMode = domain.ExecutionModeWorker })

		_, err := f.q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
		require.NoError(t, err)

		var mode string
		var amount int64
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT dispatch_mode, compute_cost_microusd FROM billing_cost_events WHERE run_id = $1`, run.ID).Scan(&mode, &amount))
		assert.Equal(t, "worker", mode)
		assert.EqualValues(t, domain.WorkerRunCostMicroUSD, amount)
	})
}

// TestRUNS146_RecordUncalledClaim pins what a claim held before its call leaves behind.
func TestRUNS146_RecordUncalledClaim(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-146 the held claim ends canceled and the run has no start deadline left", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.claimed(t, ctx, func(run *domain.JobRun) {
			expires := time.Now().Add(time.Hour)
			run.ExpiresAt = &expires
		})
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)

		require.NoError(t, f.q.RecordUncalledClaim(ctx, scopedProject(f.job.ProjectID), run.ID))

		var outcome string
		var expires *time.Time
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT a.outcome, r.expires_at FROM runs r JOIN run_attempts a ON a.run_id = r.id WHERE r.id = $1`, run.ID).
			Scan(&outcome, &expires))
		assert.Equal(t, "canceled", outcome)
		assert.Nil(t, expires, "a held run did not expire before, and does not now")
	})

	t.Run("RUNS-146 a claim that resumes a call it had made is left as it is", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.claimed(t, ctx)
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)
		f.move(t, ctx, run, domain.RunStatePaused, domain.RunStateQueued, map[string]any{"started_at": nil})
		f.move(t, ctx, run, domain.RunStateQueued, domain.RunStateRunning, nil)
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)

		require.NoError(t, f.q.RecordUncalledClaim(ctx, scopedProject(f.job.ProjectID), run.ID))
		f.move(t, ctx, run, domain.RunStatePaused, domain.RunStateCanceled, nil)

		assert.Equal(t, chargedOnce, f.books(t, ctx, run))
	})

	t.Run("RUNS-146 another project's claim is not touched", func(t *testing.T) {
		f := newChargeFixture(t, ctx)
		run := f.claimed(t, ctx)
		f.move(t, ctx, run, domain.RunStateRunning, domain.RunStatePaused, nil)

		require.NoError(t, f.q.RecordUncalledClaim(ctx, scopedProject(newID()), run.ID))
		f.move(t, ctx, run, domain.RunStatePaused, domain.RunStateCanceled, nil)

		assert.Equal(t, chargedOnce, f.books(t, ctx, run))
	})
}
