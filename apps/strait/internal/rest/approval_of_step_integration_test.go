//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// approveStep is the body of the answer that lets the step go on.
const approveStep = `{"verdict":"approve","reason_code":"approved_as_requested"}`

// askStep makes the step gate of a running pipeline run wait for ana and returns its approval with
// the path that answers it.
func (a approvalAPI) askStep(t *testing.T, name string, change func(*approvals.StepRequest)) (approval *approvals.Approval, path string) {
	t.Helper()
	ctx := store.ProjectScopedContext(t.Context(), a.project)
	pipeline := testutil.MustCreatePipeline(t, ctx, a.admin, &testutil.PipelineOpts{ProjectID: &a.project})
	step := &domain.PipelineStep{PipelineID: pipeline.ID, StepRef: "gate", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{"ana"}}
	require.NoError(t, testutil.AddPipelineStep(ctx, a.admin, step))
	run := testutil.MustCreatePipelineRun(t, ctx, a.admin, pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &a.project, Status: new(domain.WfStatusRunning)})
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, a.admin, run.ID, step.ID,
		&testutil.PipelineStepRunOpts{StepRef: new("gate"), Status: new(domain.StepWaiting)})
	ask := approvals.StepRequest{StepRunID: stepRun.ID, RunID: run.ID, Approvers: []string{"ana"}, Summary: name}
	if change != nil {
		change(&ask)
	}
	require.NoError(t, a.runs.InTx(ctx, func(ctx context.Context, tx approvals.Tx) error {
		asked, entry, err := a.service.RequestStep(ctx, tx.Queries(), testutil.AccessProjectScope(a.project), ask)
		if err != nil {
			return err
		}
		approval = asked
		return tx.Queries().AppendAuditEvents(ctx, entry)
	}))
	return approval, "/v2/approvals/" + approval.ID + "/decide"
}

func TestApproveStepRoute(t *testing.T) {
	a := newApprovalAPI(t)
	stateOf := func(t *testing.T, id string) int {
		t.Helper()
		return a.count(t, `SELECT count(*) FROM approvals WHERE id = $1 AND state = 'approved'`, id)
	}

	t.Run("PIPE-129 the route approves the approval of the step and is audited", func(t *testing.T) {
		asked, path := a.askStep(t, "approve", nil)
		before := a.woken.Load()
		got := answered[DecideApprovalResponse](t, a.as("ana", http.MethodPost, path, `{"verdict":"approve","reason_code":"approved_as_requested","note":"fine"}`), http.StatusOK)
		assert.Equal(t, asked.ID, got.Approval.ID)
		assert.Equal(t, approvals.StateApproved, got.Approval.Status)
		assert.Equal(t, approvals.ReasonAsRequested, got.Approval.ReasonCode)
		assert.Equal(t, int64(1), a.woken.Load()-before)
		assert.Equal(t, 1, a.entries(t, approvals.ActionApproved, asked.ID))
	})

	t.Run("REST-095 a step that is decided answers 409 and nothing is decided again", func(t *testing.T) {
		asked, path := a.askStep(t, "twice", nil)
		require.Equal(t, http.StatusOK, a.as("ana", http.MethodPost, path, approveStep, "Idempotency-Key", "one").Code)
		before := a.woken.Load()
		late := a.as("bo", http.MethodPost, path, approveStep)
		assert.Contains(t, []int{http.StatusNotFound, http.StatusConflict}, late.Code, "bo is no approver: %s", late.Body.String())

		expired, path := a.askStep(t, "expired", nil)
		a.exec(t, `UPDATE approvals SET state = 'expired', decided_at = now(), reason_code = 'timed_out' WHERE id = $1`, expired.ID)
		late = a.as("ana", http.MethodPost, path, approveStep)
		assert.Equal(t, http.StatusConflict, late.Code, late.Body.String())
		assert.Equal(t, before, a.woken.Load())
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM approval_decisions WHERE approval_id = ANY(ARRAY[$1, $2]::uuid[])`, asked.ID, expired.ID))
	})

	t.Run("PIPE-117 many answers at once wake the run once", func(t *testing.T) {
		asked, path := a.askStep(t, "concurrent", nil)
		before := a.woken.Load()
		group := tasks.New(t)
		for range 5 {
			group.Go(func() { a.as("ana", http.MethodPost, path, approveStep) })
		}
		group.Wait()
		assert.Equal(t, int64(1), a.woken.Load()-before)
		assert.Equal(t, 1, stateOf(t, asked.ID))
		assert.Equal(t, 1, a.entries(t, approvals.ActionApproved, asked.ID))
	})

	t.Run("APPR-022 APPR-042 a key may answer a step and is recorded as the key", func(t *testing.T) {
		asked, path := a.askStep(t, "key", func(r *approvals.StepRequest) { r.Approvers = nil })
		reader := a.key(t, "step reader", "", domain.PermissionApprovalsRead)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, path, reader, approveStep).Code)
		writer := a.key(t, "step writer", "", domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide)
		rec := a.bearer(http.MethodPost, path, writer, approveStep)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND subject_id = $2
			AND action = 'approval.approved' AND actor_id LIKE 'apikey:%'`, a.project, asked.ID))
	})

	t.Run("PIPE-125 nobody who may not answer moves the step", func(t *testing.T) {
		asked, path := a.askStep(t, "stranger", nil)
		assert.Equal(t, http.StatusNotFound, a.as("outsider", http.MethodPost, path, approveStep).Code)
		assert.Equal(t, http.StatusForbidden, a.as("viewer", http.MethodPost, path, approveStep).Code)
		other := a
		other.project = testutil.ID("approve-step-other")
		require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: other.project, OrgID: "org-approve-step-other", Name: "other"}))
		assert.Equal(t, http.StatusForbidden, other.as("ana", http.MethodPost, path, approveStep).Code, "ana has no role there")
		writer := other.key(t, "other writer", "", domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide)
		assert.Equal(t, http.StatusNotFound, other.bearer(http.MethodPost, path, writer, approveStep).Code)
		assert.Zero(t, stateOf(t, asked.ID))
	})

	t.Run("PIPE-125 the inbox lists the approval of a step", func(t *testing.T) {
		asked, _ := a.askStep(t, "inbox", nil)
		page := answered[Page[ApprovalResponse]](t, a.as("ana", http.MethodGet, "/v2/approvals?waiting=true", ""), http.StatusOK)
		var ids []string
		for _, approval := range page.Data {
			ids = append(ids, approval.ID)
		}
		assert.Contains(t, ids, asked.ID)
	})
}
