//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// refuseAudit makes the Record refuse every entry until the returned function is called.
func (s *timerStack) refuseAudit(t *testing.T) func() {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'audit entry refused'; END $$`)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_audit BEFORE INSERT ON record_entries
		FOR EACH ROW EXECUTE FUNCTION test_refuse_audit()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_audit() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}

// decisions returns the actions of the audit entries about approvals of the project.
func (s *timerStack) decisions(t *testing.T) []string {
	t.Helper()
	rows, err := s.db.Pool.Query(context.Background(), `
		SELECT action FROM record_entries
		WHERE project_id = $1 AND subject_type = 'pipeline_step_approval' ORDER BY seq`, s.project)
	require.NoError(t, err)
	defer rows.Close()
	actions := []string{}
	for rows.Next() {
		var action string
		require.NoError(t, rows.Scan(&action))
		actions = append(actions, action)
	}
	require.NoError(t, rows.Err())
	return actions
}

func TestApprovalAudit(t *testing.T) {
	ctx := context.Background()
	const reviewer = "user:reviewer"
	approval := domain.PipelineStep{StepRef: "ok", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{reviewer}}

	for name, tc := range map[string]struct {
		decide func(s *timerStack, runID string) error
		action string
		status string
	}{
		"an approval": {
			decide: func(s *timerStack, runID string) error { return s.callback.ApproveStep(ctx, runID, "ok", reviewer) },
			action: "pipeline.step.approved", status: domain.ApprovalStatusApproved,
		},
		"a rejection": {
			decide: func(s *timerStack, runID string) error {
				return s.callback.SkipStep(ctx, runID, "ok", "not now", reviewer)
			},
			action: "pipeline.step.rejected", status: domain.ApprovalStatusRejected,
		},
	} {
		t.Run("WRK-265 "+name+" is stored with its audit event or not at all", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, approval, jobStep("next", "ok"))
			pending, step := s.approvalRow(t, run.ID), s.step(t, run.ID, "ok")
			allow := s.refuseAudit(t)

			require.ErrorContains(t, tc.decide(s, run.ID), "audit entry refused")

			assert.Equal(t, pending, s.approvalRow(t, run.ID), "the decision rolled back")
			assert.Equal(t, step, s.step(t, run.ID, "ok"))
			assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID), "nothing started")
			assert.Empty(t, s.decisions(t))

			allow()
			require.NoError(t, tc.decide(s, run.ID), "the same call can be made again")

			assert.Equal(t, tc.status, s.approvalRow(t, run.ID).status)
			assert.Equal(t, []string{tc.action}, s.decisions(t))
		})
	}

	t.Run("WRK-265 a cost gate its timer approves is stored with its audit event or not at all", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, approval)
		step := s.step(t, run.ID, "ok")
		testutil.MustEditPipelineVersion(t, ctx, s.db.Pool, run.PipelineID, 0, `jsonb_set(definition, '{steps,0,cost_gate_default_action}', '"approve"')`)
		// Nobody is named as the approver of a gate.
		_, err := s.db.Pool.Exec(ctx, `UPDATE pipeline_step_approvals SET approvers = '{}' WHERE pipeline_run_id = $1`, run.ID)
		require.NoError(t, err)
		_, err = s.db.Pool.Exec(ctx, `
			INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ($1, $2, $3, now() - interval '1 second')`,
			store.TimerApprovalTimeout, "costgate:"+step.ID, s.project)
		require.NoError(t, err)
		allow := s.refuseAudit(t)

		_, err = s.driver.FireDue(ctx)
		require.NoError(t, err)
		assert.Equal(t, domain.ApprovalStatusPending, s.approvalRow(t, run.ID).status)
		require.Len(t, s.timers(t)[store.TimerApprovalTimeout], 1, "the timer is kept for another attempt")

		allow()
		require.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout))
		assert.Equal(t, domain.ApprovalStatusApproved, s.approvalRow(t, run.ID).status)
		assert.Equal(t, []string{"pipeline.step.approved"}, s.decisions(t))
	})

	// A transaction that holds the head of its project's chain while it waits for another row would
	// make every append of the project wait too, and could deadlock with one that holds the row.
	t.Run("WRK-265 an approval takes the project's chain last", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, approval, jobStep("next", "ok"))
		holder, err := s.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM pipeline_step_runs WHERE id = $1 FOR UPDATE`, s.step(t, run.ID, "next").ID)
		require.NoError(t, err)

		wg := tasks.New(t)
		wg.Go(func() { assert.NoError(t, s.callback.ApproveStep(ctx, run.ID, "ok", reviewer)) })
		s.waitForLockWaiters(t, 1)

		// The transaction that holds the row appends, as a writer of both does.
		appendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		require.NoError(t, s.queries.AppendAuditEvents(appendCtx, &domain.AuditEvent{
			ProjectID: s.project, ActorID: "system", ActorType: "system",
			Action: "job.updated", ResourceType: "job", ResourceID: s.jobID,
		}))
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()
		assert.Equal(t, []string{"pipeline.step.approved"}, s.decisions(t))
	})
}
