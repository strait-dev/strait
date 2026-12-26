//go:build integration

package pipelines_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

const reviewer = "reviewer"

// approvalStep is a step named ok that waits for the reviewer.
func approvalStep(timeoutSecs int) domain.PipelineStep {
	return domain.PipelineStep{
		StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
		ApprovalTimeoutSecs: timeoutSecs, ApprovalApprovers: []string{reviewer},
	}
}

// join gives the reviewer the permission to approve in the project.
func (s *timerStack) join(t *testing.T) {
	t.Helper()
	role := testutil.ID("reviewers-" + s.project)
	_, err := s.db.Pool.Exec(context.Background(), `
		WITH role AS (INSERT INTO project_roles (id, project_id, name, permissions) VALUES ($1, $2, 'reviewers', ARRAY[$3::text]) RETURNING id)
		INSERT INTO project_member_roles (project_id, user_id, role_id) SELECT $2, $4, id FROM role`,
		role, s.project, domain.PermissionPipelinesWrite, reviewer)
	require.NoError(t, err)
}

type approvalRow struct {
	ID, StepRunID, ActionID, State, Reason string
	DecidedAt                              *time.Time
}

func (s *timerStack) approval(t *testing.T, pipelineRunID string) approvalRow {
	t.Helper()
	rows, err := s.db.Pool.Query(context.Background(), `
		SELECT id::text, COALESCE(pipeline_step_run_id::text, ''), COALESCE(action_id::text, ''), state, COALESCE(reason_code, ''), decided_at
		FROM approvals WHERE project_id = $1 AND run_id = $2`, s.project, pipelineRunID)
	require.NoError(t, err)
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[approvalRow])
	require.NoError(t, err)
	return row
}

func (s *timerStack) decide(t *testing.T, pipelineRunID string, verdict approvals.Verdict, reason string) error {
	t.Helper()
	scope := testutil.AccessProjectScope(s.project)
	_, err := s.approvals.Decide(store.ProjectScopedContext(t.Context(), s.project), scope,
		access.Actor{Kind: access.KindUser, ID: reviewer, ProjectID: s.project},
		approvals.Answer{ApprovalID: s.approval(t, pipelineRunID).ID, Verdict: verdict, ReasonCode: reason})
	return err
}

func (s *timerStack) approve(t *testing.T, pipelineRunID string) error {
	t.Helper()
	return s.decide(t, pipelineRunID, approvals.VerdictApprove, approvals.ReasonAsRequested)
}

// elapse moves the times of an approval and its timers back.
func (s *timerStack) elapse(t *testing.T, approvalID string, by time.Duration) {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `UPDATE approvals SET requested_at = requested_at - $2::interval, expires_at = expires_at - $2::interval,
		escalate_at = escalate_at - $2::interval WHERE id = $1`, approvalID, by)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = fire_at - $2::interval WHERE subject_id = $1`, approvalID, by)
	require.NoError(t, err)
}

func (s *timerStack) fireDue(t *testing.T) int {
	t.Helper()
	taken, err := s.driver.FireDue(context.Background())
	require.NoError(t, err)
	return taken
}

// expireApproval makes the approval of the run expire.
func (s *timerStack) expireApproval(t *testing.T, pipelineRunID string) {
	t.Helper()
	s.elapse(t, s.approval(t, pipelineRunID).ID, 24*time.Hour)
	require.Positive(t, s.fireDue(t))
}

// strings returns the single text column of a query whose first argument is the project.
func (s *timerStack) strings(t *testing.T, query string) []string {
	t.Helper()
	rows, err := s.db.Pool.Query(context.Background(), query, s.project)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return got
}

// decisions are the Record entries about approvals, in order.
func (s *timerStack) decisions(t *testing.T) []string {
	t.Helper()
	return s.strings(t, `SELECT action FROM record_entries WHERE project_id = $1 AND action LIKE 'approval.%' ORDER BY seq`)
}

func (s *timerStack) notices(t *testing.T) []string {
	t.Helper()
	return s.strings(t, `SELECT event_type FROM notification_deliveries WHERE project_id = $1 ORDER BY created_at, id`)
}

func (s *timerStack) channel(t *testing.T, name string, enabled bool) {
	t.Helper()
	require.NoError(t, s.queries.CreateNotificationChannel(context.Background(), &domain.NotificationChannel{
		ProjectID: s.project, ChannelType: "webhook", Name: name, Config: []byte(`{"url":"https://example.com/hook"}`), Enabled: enabled,
	}))
}

func newApprovalStack(t *testing.T) *timerStack {
	t.Helper()
	s := newTimerStack(t)
	s.join(t)
	return s
}

func TestConform_ApprovalStep(t *testing.T) {
	ctx := context.Background()

	t.Run("ACT-087 PIPE-112 PIPE-125 APPR-087 a step asks for its approval with no action and tells every enabled channel", func(t *testing.T) {
		s := newApprovalStack(t)
		s.channel(t, "one", true)
		s.channel(t, "two", true)
		s.channel(t, "off", false)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))

		step, row := s.step(t, run.ID, "ok"), s.approval(t, run.ID)
		assert.Equal(t, domain.StepWaiting, step.Status)
		assert.Equal(t, approvalRow{ID: row.ID, StepRunID: step.ID, State: approvals.StatePending}, row)
		assert.Equal(t, []string{domain.NotificationEventApprovalRequested, domain.NotificationEventApprovalRequested}, s.notices(t))
		assert.Empty(t, s.strings(t, `SELECT id::text FROM run_waits WHERE project_id = $1`), "an event can never answer for a person")

		require.NoError(t, s.approve(t, run.ID))
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionApproved}, s.decisions(t))
		assert.Empty(t, s.strings(t, `SELECT id::text FROM approvals WHERE project_id = $1 AND action_id IS NOT NULL`),
			"the approval of a step is no action, so it has no receipt")
	})

	t.Run("PIPE-114 APPR-082 APPR-086 an approval completes the step, starts the next and names who did it", func(t *testing.T) {
		s := newApprovalStack(t)
		s.channel(t, "one", true)
		run := s.run(t, approvalStep(0), jobStep("next", "ok"))
		require.NoError(t, s.approve(t, run.ID))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "ok").Status)
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID))
		assert.Equal(t, []string{domain.NotificationEventApprovalRequested, domain.NotificationEventApprovalCompleted}, s.notices(t))
		assert.Equal(t, []string{"user reviewer"}, s.strings(t,
			`SELECT actor_type || ' ' || actor_id FROM record_entries WHERE project_id = $1 AND action = 'approval.approved'`))

		require.ErrorIs(t, s.decide(t, run.ID, approvals.VerdictReject, approvals.ReasonTooRisky), approvals.ErrAlreadyDecided)
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID))
	})

	t.Run("APPR-083 a rejection fails the step and its failure policy applies", func(t *testing.T) {
		s := newApprovalStack(t)
		gate := approvalStep(0)
		gate.OnFailure = domain.Continue
		run := s.run(t, gate, jobStep("next", "ok"))
		require.NoError(t, s.decide(t, run.ID, approvals.VerdictReject, approvals.ReasonTooRisky))

		step := s.step(t, run.ID, "ok")
		assert.Equal(t, domain.StepFailed, step.Status)
		assert.Equal(t, "approval rejected: "+approvals.ReasonTooRisky, step.Error)
		assert.Equal(t, approvals.ReasonTooRisky, s.approval(t, run.ID).Reason)
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID), "continue starts the next step")
	})

	t.Run("PIPE-118 APPR-083 a step an operator skips cancels its approval, and a late answer is refused", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))
		require.NoError(t, s.callback.SkipStep(ctx, run.ID, "ok", "not needed", "user:operator"))

		row := s.approval(t, run.ID)
		assert.Equal(t, approvals.StateCanceled, row.State)
		assert.Equal(t, approvals.ReasonStepSkipped, row.Reason)
		require.Error(t, s.approve(t, run.ID))
		s.elapse(t, row.ID, 24*time.Hour)
		s.fireDue(t)
		assert.Equal(t, row.State, s.approval(t, run.ID).State)
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID))
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionCanceled}, s.decisions(t))
	})

	t.Run("PIPE-126 an answer with an edit is refused, because a step has nothing to edit", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600))
		require.ErrorIs(t, s.decide(t, run.ID, "edit_then_approve", approvals.ReasonAsRequested), approvals.ErrInvalidEdit)
		assert.Equal(t, approvals.StatePending, s.approval(t, run.ID).State)
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "ok").Status)
	})

	t.Run("PIPE-127 a run is running while one step waits for a person and another runs", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600), jobStep("work"))
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		require.NoError(t, s.approve(t, run.ID))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("APPR-085 the approval and the event wait of another step settle on their own", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600),
			domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "go", EventTimeoutSecs: 600})
		require.NoError(t, s.approve(t, run.ID))
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "ok").Status)
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "wait").Status)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
	})

	t.Run("APPR-047 APPR-089 ending the run cancels its approval in the same commit", func(t *testing.T) {
		s := newApprovalStack(t)
		s.channel(t, "one", true)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)

		row := s.approval(t, run.ID)
		assert.Equal(t, approvals.StateCanceled, row.State)
		assert.Equal(t, approvals.ReasonRunEnded, row.Reason)
		require.Error(t, s.approve(t, run.ID))
		assert.Equal(t, row, s.approval(t, run.ID))
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID))
		assert.Len(t, s.notices(t), 2, "the request and its end")
	})
}

func TestConform_ApprovalStepTimers(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-119 APPR-039 APPR-084 an approval nobody answered expires and its step fails", func(t *testing.T) {
		s := newApprovalStack(t)
		s.channel(t, "one", true)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))
		s.elapse(t, s.approval(t, run.ID).ID, 599*time.Second)
		s.fireDue(t)
		require.Equal(t, approvals.StatePending, s.approval(t, run.ID).State, "APPR-037 a second before the expiry")
		s.elapse(t, s.approval(t, run.ID).ID, 2*time.Second)
		s.fireDue(t)

		step := s.step(t, run.ID, "ok")
		assert.Equal(t, domain.StepFailed, step.Status)
		assert.Equal(t, "approval timed out", step.Error)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, approvals.StateExpired, s.approval(t, run.ID).State)
		assert.Equal(t, []string{domain.NotificationEventApprovalRequested, domain.NotificationEventApprovalReminder, domain.NotificationEventApprovalExpired}, s.notices(t))
		assert.Equal(t, []string{"system"}, s.strings(t,
			`SELECT actor_type FROM record_entries WHERE project_id = $1 AND action = 'approval.expired'`))
		assert.Zero(t, s.fireDue(t))
	})

	t.Run("EVT-322 PIPE-122 APPR-036 APPR-043 one reminder goes out at half of the time", func(t *testing.T) {
		s := newApprovalStack(t)
		s.channel(t, "one", true)
		run := s.run(t, approvalStep(600))
		id := s.approval(t, run.ID).ID
		s.elapse(t, id, 299*time.Second)
		s.fireDue(t)
		assert.Equal(t, []string{domain.NotificationEventApprovalRequested}, s.notices(t))
		s.elapse(t, id, 2*time.Second)
		s.fireDue(t)
		_, err := s.db.Pool.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('approval_escalation', $1, $2, now())
			ON CONFLICT DO NOTHING`, id, s.project)
		require.NoError(t, err)
		s.fireDue(t)
		assert.Equal(t, []string{domain.NotificationEventApprovalRequested, domain.NotificationEventApprovalReminder}, s.notices(t),
			"a timer that fires twice reminds once")
		assert.Equal(t, approvals.StatePending, s.approval(t, run.ID).State)
	})

	t.Run("APPR-046 the reminder is due at half of a short and of a long timeout", func(t *testing.T) {
		s := newApprovalStack(t)
		for _, timeout := range []int{600, 7 * 24 * 3600} {
			run := s.run(t, approvalStep(timeout))
			var escalates, expires float64
			require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT extract(epoch FROM escalate_at - requested_at)::float8,
				extract(epoch FROM expires_at - requested_at)::float8 FROM approvals WHERE run_id = $1`, run.ID).Scan(&escalates, &expires))
			assert.InDelta(t, float64(timeout), expires, 1)
			assert.InDelta(t, float64(timeout)/2, escalates, 1)
		}
	})

	t.Run("APPR-009 an approval with no timeout waits without end", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(0))
		assert.Empty(t, s.timers(t)[store.TimerApprovalExpiry])
		assert.Empty(t, s.timers(t)[store.TimerApprovalEscalation])
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "ok").Status)
	})

	for action, want := range map[string]struct {
		state string
		step  domain.StepRunStatus
		runs  int
	}{"approve": {approvals.StateApproved, domain.StepRunning, 1}, "reject": {approvals.StateExpired, domain.StepFailed, 0}} {
		t.Run("PIPE-121 APPR-042 a cost gate that times out with default action "+action, func(t *testing.T) {
			s := newApprovalStack(t)
			run := s.run(t, costGate(action))
			require.Equal(t, domain.StepWaiting, s.step(t, run.ID, "spend").Status)

			s.expireApproval(t, run.ID)
			assert.Equal(t, want.state, s.approval(t, run.ID).State)
			step := s.step(t, run.ID, "spend")
			assert.Equal(t, want.step, step.Status)
			assert.Equal(t, want.runs, s.jobRuns(t, step.ID))
			assert.Equal(t, []string{"system"}, s.strings(t, `SELECT actor_type FROM record_entries
				WHERE project_id = $1 AND action <> 'approval.requested' AND action LIKE 'approval.%'`), "a system decision is in the Record")
		})
	}

	t.Run("APPR-029 an approve that races the expiry has one winner", func(t *testing.T) {
		s := newApprovalStack(t)
		for range 8 {
			run := s.run(t, approvalStep(600), jobStep("next", "ok"))
			s.elapse(t, s.approval(t, run.ID).ID, 600*time.Second)
			wg := tasks.New(t)
			wg.Go(func() { _ = s.approve(t, run.ID) })
			wg.Go(func() { s.fireDue(t) })
			wg.Wait()

			step, started := s.step(t, run.ID, "ok"), s.jobRuns(t, s.step(t, run.ID, "next").ID)
			if s.approval(t, run.ID).State == approvals.StateApproved {
				assert.Equal(t, domain.StepCompleted, step.Status)
				assert.Equal(t, 1, started)
				continue
			}
			assert.Equal(t, approvals.StateExpired, s.approval(t, run.ID).State)
			assert.Equal(t, domain.StepFailed, step.Status)
			assert.Zero(t, started)
		}
	})

	t.Run("APPR-028 an approval, a rejection and a skip at once end in one of them", func(t *testing.T) {
		s := newApprovalStack(t)
		for range 8 {
			run := s.run(t, approvalStep(600), jobStep("next", "ok"))
			wg := tasks.New(t)
			wg.Go(func() { _ = s.approve(t, run.ID) })
			wg.Go(func() { _ = s.decide(t, run.ID, approvals.VerdictReject, approvals.ReasonTooRisky) })
			wg.Go(func() { _ = s.callback.SkipStep(ctx, run.ID, "ok", "not needed", "user:operator") })
			wg.Wait()

			started := s.jobRuns(t, s.step(t, run.ID, "next").ID)
			switch step := s.step(t, run.ID, "ok"); s.approval(t, run.ID).State {
			case approvals.StateApproved:
				assert.Equal(t, domain.StepCompleted, step.Status)
				assert.Equal(t, 1, started)
			case approvals.StateRejected:
				assert.Equal(t, domain.StepFailed, step.Status)
				assert.Zero(t, started)
			default:
				assert.Equal(t, domain.StepSkipped, step.Status)
				assert.Equal(t, 1, started)
			}
		}
	})

	// A decision locks the pipeline run and then the approval, so an expiry that locked them the
	// other way round would deadlock with it.
	t.Run("APPR-029 an expiry takes the pipeline run before its approval", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600))
		s.elapse(t, s.approval(t, run.ID).ID, time.Hour)
		release := s.holdRun(t, run.ID)
		wg := tasks.New(t)
		wg.Go(func() { s.fireDue(t) })
		s.waitForLockWaiters(t, 1)
		_, err := s.db.Pool.Exec(ctx, `SELECT 1 FROM approvals WHERE run_id = $1 FOR UPDATE NOWAIT`, run.ID)
		assert.NoError(t, err, "the waiting expiry holds no approval")
		release()
		wg.Wait()
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "ok").Status)
	})
}

// costGate is a job step named spend whose estimated cost is always over its limit.
func costGate(action string) domain.PipelineStep {
	step := jobStep("spend")
	step.CostGateThresholdMicrousd, step.CostGateTimeoutSecs, step.CostGateDefaultAction = 1, 600, action
	return step
}

func TestConform_ApprovedCostGateRunsItsJob(t *testing.T) {
	ctx := context.Background()
	// started checks that the step runs its job once and that its cost was asked for once.
	started := func(t *testing.T, s *timerStack, runID string) {
		t.Helper()
		step := s.step(t, runID, "spend")
		assert.Equal(t, domain.StepRunning, step.Status)
		assert.Equal(t, 1, s.jobRuns(t, step.ID))
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionApproved}, s.decisions(t))
	}
	// held checks that the step was approved and waits for its start.
	held := func(t *testing.T, s *timerStack, runID string) {
		t.Helper()
		step := s.step(t, runID, "spend")
		assert.Equal(t, domain.StepWaiting, step.Status)
		assert.Nil(t, step.StartedAt)
		assert.Zero(t, s.jobRuns(t, step.ID))
	}

	t.Run("PIPE-121 an approved cost gate starts its job, and the next step waits for that job", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, costGate(""), jobStep("next", "spend"))
		assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "spend").ID))
		require.NoError(t, s.approve(t, run.ID))
		started(t, s, run.ID)
		assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID))

		require.NoError(t, s.callback.ReconcilePipelineRun(ctx, run.ID))
		started(t, s, run.ID)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "spend"), domain.RunStateCompleted, nil))
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID))
	})

	t.Run("PIPE-121 a rejected cost gate fails its step and runs nothing", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, costGate("approve"))
		require.NoError(t, s.decide(t, run.ID, approvals.VerdictReject, approvals.ReasonTooRisky))
		step := s.step(t, run.ID, "spend")
		assert.Equal(t, domain.StepFailed, step.Status)
		assert.Zero(t, s.jobRuns(t, step.ID))
	})

	t.Run("PIPE-121 a cost gate approved while the run is paused starts when it resumes", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, costGate(""))
		_, err := s.db.Pool.Exec(ctx, `UPDATE runs SET state = 'paused' WHERE id = $1`, run.ID)
		require.NoError(t, err)
		require.NoError(t, s.approve(t, run.ID))
		held(t, s, run.ID)

		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
		started(t, s, run.ID)
	})

	t.Run("PIPE-121 a cost gate approved while another step has the only place starts after it", func(t *testing.T) {
		s := newApprovalStack(t)
		gate, work := costGate(""), jobStep("work")
		gate.ConcurrencyKey, work.ConcurrencyKey = "one", "one"
		run := s.run(t, gate, work)
		require.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "work").ID))
		require.NoError(t, s.approve(t, run.ID))
		held(t, s, run.ID)

		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "work"), domain.RunStateCompleted, nil))
		started(t, s, run.ID)
	})

	t.Run("WRK-265 an approval whose Record entry is refused starts nothing", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, costGate(""))
		step := s.step(t, run.ID, "spend")
		allow := s.refuseAudit(t)
		require.ErrorContains(t, s.approve(t, run.ID), "audit entry refused")
		assert.Equal(t, step, s.step(t, run.ID, "spend"))
		assert.Zero(t, s.jobRuns(t, step.ID))
		allow()
		require.NoError(t, s.approve(t, run.ID))
		started(t, s, run.ID)
	})

	t.Run("APPR-029 an approve that races the timeout of a cost gate starts its job once", func(t *testing.T) {
		s := newApprovalStack(t)
		for range 8 {
			run := s.run(t, costGate("approve"))
			s.elapse(t, s.approval(t, run.ID).ID, 600*time.Second)
			wg := tasks.New(t)
			wg.Go(func() { _ = s.approve(t, run.ID) })
			wg.Go(func() { s.fireDue(t) })
			wg.Wait()
			step := s.step(t, run.ID, "spend")
			assert.Equal(t, domain.StepRunning, step.Status)
			assert.Equal(t, 1, s.jobRuns(t, step.ID))
		}
	})
}

func TestConform_ApprovalStepIsAtomic(t *testing.T) {
	ctx := context.Background()

	for name, end := range map[string]func(*testing.T, *timerStack, string) error{
		"an approval": func(t *testing.T, s *timerStack, runID string) error { return s.approve(t, runID) },
		"a rejection": func(t *testing.T, s *timerStack, runID string) error {
			return s.decide(t, runID, approvals.VerdictReject, approvals.ReasonTooRisky)
		},
		"a skip": func(_ *testing.T, s *timerStack, runID string) error {
			return s.callback.SkipStep(ctx, runID, "ok", "not now", "user:operator")
		},
		"the end of the run": func(_ *testing.T, s *timerStack, runID string) error {
			_, err := s.cancelRuns(ctx, runID)
			return err
		},
	} {
		t.Run("WRK-265 APPR-088 "+name+" is stored with its Record entry and the progress of the run, or not at all", func(t *testing.T) {
			s := newApprovalStack(t)
			run := s.run(t, approvalStep(600), jobStep("next", "ok"))
			pending, step := s.approval(t, run.ID), s.step(t, run.ID, "ok")
			allow := s.refuseAudit(t)
			require.ErrorContains(t, end(t, s, run.ID), "audit entry refused")

			assert.Equal(t, pending, s.approval(t, run.ID))
			assert.Equal(t, step, s.step(t, run.ID, "ok"))
			assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID))
			assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))

			allow()
			require.NoError(t, end(t, s, run.ID), "the same call can be made again")
			assert.NotEqual(t, approvals.StatePending, s.approval(t, run.ID).State)
		})
	}

	t.Run("WRK-265 an expiry whose Record entry is refused is tried again", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600))
		id := s.approval(t, run.ID).ID
		s.elapse(t, id, time.Hour)
		allow := s.refuseAudit(t)
		s.fireDue(t)
		assert.Equal(t, approvals.StatePending, s.approval(t, run.ID).State)
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "ok").Status)
		allow()
		s.elapse(t, id, time.Hour)
		s.fireDue(t)
		assert.Equal(t, approvals.StateExpired, s.approval(t, run.ID).State)
		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "ok").Status)
	})

	// A transaction that holds the head of its project's chain while it waits for another row would
	// make every append of the project wait too, and could deadlock with one that holds the row.
	t.Run("WRK-265 a decision takes the project's chain last", func(t *testing.T) {
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))
		holder, err := s.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM pipeline_step_runs WHERE id = $1 FOR UPDATE`, s.step(t, run.ID, "next").ID)
		require.NoError(t, err)

		wg := tasks.New(t)
		wg.Go(func() { assert.NoError(t, s.approve(t, run.ID)) })
		s.waitForLockWaiters(t, 1)
		appendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		require.NoError(t, s.queries.AppendAuditEvents(appendCtx, &domain.AuditEvent{
			ProjectID: s.project, ActorID: "system", ActorType: "system",
			Action: "job.updated", ResourceType: "job", ResourceID: s.jobID,
		}))
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionApproved}, s.decisions(t))
	})
}

func TestConform_ApprovalRuns(t *testing.T) {
	t.Run("APPR-030 APPR-039 only runs of the named project that have not ended are open", func(t *testing.T) {
		s := newApprovalStack(t)
		open, ended := s.run(t, approvalStep(0)), s.run(t, approvalStep(0))
		_, err := s.cancelRuns(t.Context(), ended.ID)
		require.NoError(t, err)
		err = s.callback.ApprovalRuns().InTx(store.PlatformContext(t.Context(), store.PlatformPipeline),
			func(ctx context.Context, tx approvals.Tx) error {
				got, err := tx.LockRuns(ctx, []approvals.Run{
					{ProjectID: s.project, RunID: open.ID}, {ProjectID: s.project, RunID: ended.ID}, {ProjectID: testutil.ID("another"), RunID: open.ID},
				})
				assert.Equal(t, []approvals.Run{{ProjectID: s.project, RunID: open.ID}}, got)
				return err
			})
		require.NoError(t, err)
	})

	t.Run("APPR-030 an answer against the end of the run has one winner", func(t *testing.T) {
		s := newApprovalStack(t)
		for range 8 {
			run := s.run(t, approvalStep(600), jobStep("next", "ok"))
			wg := tasks.New(t)
			wg.Go(func() { _ = s.approve(t, run.ID) })
			wg.Go(func() {
				_, err := s.cancelRuns(context.Background(), run.ID)
				var refused *pipelines.StepRefusedError
				assert.True(t, err == nil || errors.As(err, &refused), "%v", err)
			})
			wg.Wait()
			assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
			assert.NotEqual(t, approvals.StatePending, s.approval(t, run.ID).State)
			if s.approval(t, run.ID).State == approvals.StateCanceled {
				assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID))
			}
		}
	})
}
