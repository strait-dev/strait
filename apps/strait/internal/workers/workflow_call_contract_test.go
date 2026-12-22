package workers_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workers"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workflows"
)

// DISP-007: the assignment of a workflow call carries the call in workflow_call, no HMAC and no job slug, and a
// call token the workflow routes accept for that run, claim, attempt and assignment only.
func TestWorkflowAssignment_CallTokenOfTheRun_DISP007(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	now := time.Now()
	call, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2", BudgetMs: 1000})
	require.NoError(t, err)
	task := store.GatewayTask{
		ID: "task-1", WorkerID: "w1", RunID: runID, ProjectID: "proj-a", Attempt: 2,
		Payload: json.RawMessage(`{"order":1}`),
		Call: domain.WorkerCall{
			Queue: "default", Claim: 9, Deadline: now.Add(time.Minute), TokenExpiresAt: now.Add(2 * time.Minute),
			IdempotencyKey: "ik",
			Workflow:       &domain.WorkerWorkflowCall{Slug: "checkout", CodeVersion: "v2", EnvironmentID: "env", MaxSteps: 500, Call: call},
		},
	}

	a, err := workers.SignAssignmentForTest("key", task, now)
	require.NoError(t, err)
	assert.Equal(t, workerv1.RunKind_RUN_KIND_WORKFLOW, a.GetRunKind())
	assert.Empty(t, a.GetJobSlug())
	assert.Empty(t, a.GetHmacSignature())
	assert.Equal(t, "checkout", a.GetWorkflowCall().GetWorkflow())
	assert.Equal(t, int64(9), a.GetClaimGeneration())

	token, err := workflows.ParseCallToken("key", a.GetRunTokenJwt(), time.Now)
	require.NoError(t, err)
	assert.Equal(t, workflows.Caller{
		RunID: runID, ProjectID: "proj-a", EnvironmentID: "env", Attempt: 2, Claim: 9, AssignmentID: "task-1", MaxSteps: 500,
	}, token.Caller())

	// The call of a cleanup run carries the signed cleanup flag, so it saves only its cleanups (specs/workflowcleanup,
	// NoNewStep).
	task.Call.Workflow.Cleanup = true
	a, err = workers.SignAssignmentForTest("key", task, now)
	require.NoError(t, err)
	token, err = workflows.ParseCallToken("key", a.GetRunTokenJwt(), time.Now)
	require.NoError(t, err)
	assert.True(t, token.Caller().Cleanup, "the call token of a cleanup run says so")
	task.Call.Workflow.Cleanup = false

	// A call that names another version than its task is never sent.
	task.Call.Workflow.CodeVersion = "v3"
	_, err = workers.SignAssignmentForTest("key", task, now)
	require.Error(t, err)
}

// DISP-112: a TaskResult.workflow_outcome is stored as the outcome document of an HTTP call, which the engine
// reads with ParseOutcome; an output the gateway refuses fails the answer instead of dropping the output.
func TestJudgeWorkflowResult_OutcomeDocument_DISP112(t *testing.T) {
	t.Parallel()
	completed := &workerv1.TaskResult{
		RunId: "run_1", Status: string(workertask.StatusSuccess), OutputJson: []byte(`{"ok":true}`),
		WorkflowOutcome: &workerv1.WorkflowOutcome{Outcome: workflows.OutcomeCompleted, Met: 3},
	}
	stored, refusal := workers.JudgeResultForTest(completed)
	require.Nil(t, refusal)
	assert.Equal(t, workertask.StatusSuccess, stored.Status)
	outcome, err := workflows.ParseOutcome(stored.Output)
	require.NoError(t, err)
	assert.Equal(t, workflows.OutcomeCompleted, outcome.Outcome)
	require.NotNil(t, outcome.Met)
	assert.Equal(t, 3, *outcome.Met)
	assert.JSONEq(t, `{"ok":true}`, string(outcome.Output))

	failed := &workerv1.TaskResult{
		RunId: "run_1", Status: string(workertask.StatusSuccess),
		WorkflowOutcome: &workerv1.WorkflowOutcome{
			Outcome: workflows.OutcomeFailed, Met: 1, Error: &workerv1.StepError{Message: "card declined"},
		},
	}
	stored, refusal = workers.JudgeResultForTest(failed)
	require.Nil(t, refusal)
	assert.Equal(t, workertask.StatusFailed, stored.Status)
	outcome, err = workflows.ParseOutcome(stored.Output)
	require.NoError(t, err)
	assert.Equal(t, "card declined", outcome.Error.Message)

	both := &workerv1.TaskResult{
		RunId: "run_1", Status: string(workertask.StatusSuccess), OutputJson: []byte(`1`),
		OutputRef:       &workerv1.ValueRef{Uri: "s3://b/k", SizeBytes: 1},
		WorkflowOutcome: &workerv1.WorkflowOutcome{Outcome: workflows.OutcomeCompleted, Met: 1},
	}
	stored, refusal = workers.JudgeResultForTest(both)
	assert.NotNil(t, refusal)
	assert.Equal(t, workertask.StatusFailed, stored.Status)
	assert.Empty(t, stored.Output)
	assert.NotNil(t, both.GetWorkflowOutcome(), "the message of the worker is left as it came")
}
