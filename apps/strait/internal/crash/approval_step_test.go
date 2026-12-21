//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// resumeBound is how soon a run goes on after the answer to its approval.
const resumeBound = 5 * time.Second

type heldApproval struct {
	ID, State string
	ExpiresAt time.Time
	Decisions int
	Entries   int
}

func readApproval(ctx context.Context, t *testing.T, s *Stack, runID string) heldApproval {
	t.Helper()
	var a heldApproval
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT a.id::text, a.state, a.expires_at,
		       (SELECT count(*) FROM approval_decisions d WHERE d.approval_id = a.id),
		       (SELECT count(*) FROM record_entries e WHERE e.project_id = a.project_id AND e.action = 'approval.approved' AND e.subject_id = a.id::text)
		  FROM approvals a WHERE a.run_id = $1`, runID).Scan(&a.ID, &a.State, &a.ExpiresAt, &a.Decisions, &a.Entries))
	return a
}

// TestApprovalStepHeldAcrossCrashes holds the approvals of pipeline steps for three days while the
// processes die around them, and answers one with every engine process down.
func TestApprovalStepHeldAcrossCrashes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	s, first, second := startTwoWorkers(t)
	engines := []*Process{first, second}
	pipelineID := shapePipeline(ctx, t, s, "held", []map[string]any{
		{"step_ref": StepApprove, "step_type": string(domain.PipelineStepTypeApproval), "approval_approvers": []string{PipelineApprover}, "approval_timeout_secs": 7 * 24 * 3600},
		{"step_ref": StepFinish, "depends_on": []string{StepApprove}},
	})
	start := func() string {
		runID, err := s.TriggerPipeline(ctx, pipelineID, uuid.NewString())
		require.NoError(t, err)
		_, err = s.WaitStep(ctx, runID, StepApprove, approvalPending)
		require.NoError(t, err)
		return runID
	}
	downtime, uptime := start(), start()

	// Three days pass: every time of the approvals moves back, as their timers do.
	_, err := s.DB.Exec(ctx, `
		WITH moved AS (
			UPDATE approvals SET requested_at = requested_at - interval '3 days', expires_at = expires_at - interval '3 days',
				escalate_at = escalate_at - interval '3 days' WHERE project_id = $1 RETURNING id
		)
		UPDATE timers SET fire_at = fire_at - interval '3 days' WHERE subject_id IN (SELECT id::text FROM moved)`, s.ProjectID())
	require.NoError(t, err)
	before := readApproval(ctx, t, s, downtime)
	for range 2 {
		for _, p := range engines {
			require.NoError(t, p.Kill())
		}
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
	}

	t.Run("APPR-035 a restart neither ends an approval nor gives it more time", func(t *testing.T) {
		assert.Equal(t, before, readApproval(ctx, t, s, downtime))
	})

	t.Run("PIPE-128 an answer given while every engine process is down is applied once", func(t *testing.T) {
		for _, p := range engines {
			require.NoError(t, p.Kill())
		}
		require.NoError(t, s.ApproveStep(ctx, downtime, StepApprove))
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		_, err := s.WaitStep(ctx, downtime, StepFinish, func(st StepRunState) bool { return st.Status == domain.StepCompleted })
		require.NoError(t, err)
		got := readApproval(ctx, t, s, downtime)
		assert.Equal(t, heldApproval{ID: got.ID, State: approvals.StateApproved, ExpiresAt: got.ExpiresAt, Decisions: 1, Entries: 1}, got)
		status, jobRuns := stepCounts(ctx, t, s, downtime)
		assert.Equal(t, map[string]string{StepApprove: "completed", StepFinish: "completed"}, status)
		assert.Equal(t, 1, jobRuns[StepFinish])
	})

	t.Run("DUR-084 the answer after three days resumes the run in under five seconds, once", func(t *testing.T) {
		answered := time.Now()
		require.NoError(t, s.ApproveStep(ctx, uptime, StepApprove))
		_, err := s.WaitStep(ctx, uptime, StepFinish, func(st StepRunState) bool { return st.Status == domain.StepCompleted })
		require.NoError(t, err)
		assert.Less(t, time.Since(answered), resumeBound)
		_, jobRuns := stepCounts(ctx, t, s, uptime)
		assert.Equal(t, 1, jobRuns[StepFinish])
		assert.Equal(t, 1, readApproval(ctx, t, s, uptime).Decisions)
	})
}

// TestApprovedCostGateSurvivesACrash kills the process that stores the approval of a cost gate before
// the step has its job: the API for the answer of a person, and the engine for a gate that passes
// because nobody answered. Neither the approval nor the job may exist without the other.
func TestApprovedCostGateSurvivesACrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()
	s := Start(t, Config{Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "engine-1", Mode: ModeEngine}}})
	watchPipelines(t, s)
	api, engine := s.Process("api"), s.Process("engine-1")

	ask := func(t *testing.T, name string) string {
		t.Helper()
		pipelineID := shapePipeline(ctx, t, s, name, []map[string]any{{"step_ref": StepFinish}})
		// The API takes no cost gate, so the next version gets it here.
		queries := store.New(s.DB)
		pipeline, err := queries.GetPipeline(ctx, pipelineID)
		require.NoError(t, err)
		steps, err := queries.ListStepsByPipeline(ctx, pipelineID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		steps[0].CostGateThresholdMicrousd, steps[0].CostGateTimeoutSecs, steps[0].CostGateDefaultAction = 1, 3600, "approve"
		require.NoError(t, queries.PublishPipeline(ctx, pipeline, steps))
		runID, err := s.TriggerPipeline(ctx, pipelineID, uuid.NewString())
		require.NoError(t, err)
		_, err = s.WaitStep(ctx, runID, StepFinish, approvalPending)
		require.NoError(t, err)
		return runID
	}
	undecided := func(t *testing.T, runID string) {
		t.Helper()
		assert.Equal(t, approvals.StatePending, readApproval(ctx, t, s, runID).State)
		status, jobRuns := stepCounts(ctx, t, s, runID)
		assert.Equal(t, map[string]string{StepFinish: "waiting"}, status)
		assert.Zero(t, jobRuns[StepFinish])
	}
	ranOnce := func(t *testing.T, runID string) {
		t.Helper()
		_, err := s.WaitStep(ctx, runID, StepFinish, func(st StepRunState) bool { return st.Status == domain.StepCompleted })
		require.NoError(t, err)
		_, jobRuns := stepCounts(ctx, t, s, runID)
		assert.Equal(t, 1, jobRuns[StepFinish])
		assert.Equal(t, approvals.StateApproved, readApproval(ctx, t, s, runID).State)
		var ends int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT count(*) FROM record_entries e JOIN approvals a ON a.project_id = e.project_id AND a.id::text = e.subject_id
			WHERE a.run_id = $1 AND e.action LIKE 'approval.%' AND e.action <> $2`, runID, approvals.ActionRequested).Scan(&ends))
		assert.Equal(t, 1, ends, "one end in the Record")
	}

	t.Run("PIPE-121 the API is killed between the approval and the start of the job", func(t *testing.T) {
		runID := ask(t, "gate-person")
		require.NoError(t, api.Kill())
		require.NoError(t, waitExit(ctx, api))
		startArmed(ctx, t, api, crashpoint.PipelineAfterGateApproved)
		require.Error(t, s.ApproveStep(ctx, runID, StepFinish))
		require.NoError(t, waitExit(ctx, api))
		undecided(t, runID)

		require.NoError(t, api.Start(ctx))
		require.NoError(t, s.ApproveStep(ctx, runID, StepFinish), "the same answer can be given again")
		ranOnce(t, runID)
	})

	t.Run("PIPE-121 the engine is killed between the timeout that approves and the start of the job", func(t *testing.T) {
		runID := ask(t, "gate-timeout")
		require.NoError(t, engine.Kill())
		require.NoError(t, waitExit(ctx, engine))
		_, err := s.DB.Exec(ctx, `
			WITH moved AS (
				UPDATE approvals SET requested_at = requested_at - interval '2 hours', expires_at = expires_at - interval '2 hours',
					escalate_at = escalate_at - interval '2 hours' WHERE run_id = $1 RETURNING id
			)
			UPDATE timers SET fire_at = fire_at - interval '2 hours' WHERE subject_id IN (SELECT id::text FROM moved)`, runID)
		require.NoError(t, err)
		startArmed(ctx, t, engine, crashpoint.PipelineAfterGateApproved)
		require.NoError(t, waitExit(ctx, engine))
		undecided(t, runID)

		require.NoError(t, engine.Start(ctx))
		ranOnce(t, runID)
	})
}
