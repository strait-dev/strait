//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog/gwtrace"
	"strait/internal/testutil/tracelog/wftrace"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// workflowRun writes a worker-mode run of the workflow slug in codeVersion, which a worker registered, and claims
// it. It returns the run as the engine that claimed it holds it.
func (r *routing) workflowRun(slug, codeVersion string) *domain.JobRun {
	r.t.Helper()
	ctx := context.Background()
	run := &domain.JobRun{ID: uuid.Must(uuid.NewV7()).String(), ProjectID: r.projectID, QueueName: r.job.Queue, Attempt: 1}
	_, err := r.env.DB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts, dispatch_mode,
		    queue_name, priority, queued_at)
		SELECT $1, f.project_id, 'workflow', f.id, v.id, 'queued', 1, 3, 'worker', $4, 5, now()
		FROM workflows f JOIN workflow_versions v ON v.workflow_id = f.id AND v.code_version = $3
		WHERE f.project_id = $2 AND f.slug = $5`, run.ID, r.projectID, codeVersion, run.QueueName, slug)
	require.NoError(r.t, err)
	require.NoError(r.t, r.q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
	require.NoError(r.t, r.env.DB.Pool.QueryRow(ctx,
		`SELECT claim_generation FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, run.ID).Scan(&run.ClaimGeneration))
	return run
}

// DISP-008: a call of a worker-mode workflow run goes only to a worker that serves the workflow in the code
// version of the run, through the gateway that holds its stream, and the answer comes back to the engine that
// waits for it.
func TestSenderWorkflowDispatch_RoutesToTheWorkerOfTheVersion_DISP008(t *testing.T) {
	routeWorkflowCall(t)
}

// routeWorkflowCall runs DISP-008 and returns the run as specs/gatewayroute names it, from the claim to the
// answer the engine reads: the task row it wrote, delivered by g1, holds the result.
func routeWorkflowCall(t *testing.T) *wftrace.Recorder {
	t.Helper()
	r := newRouting(t)
	r.apiKey(domain.ScopeWorkflowsWrite)
	g1 := r.liveGateway("g1")
	old := g1.connect("w-v1", workerOptions{slots: 2, work: neverAnswers, workflows: []string{"checkout"}, codeVersion: "v1"})
	current := g1.connect("w-v2", workerOptions{slots: 2, work: neverAnswers, workflows: []string{"checkout"}, codeVersion: "v2"})
	sender := r.engine(r.q, r.q)

	trace := gwtrace.New()
	run := r.workflowRun("checkout", "v2")
	require.NoError(t, trace.Record("ClaimRun", nil, gwtrace.Run("running"), gwtrace.Owned(true)))

	encoded, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2", BudgetMs: 1000})
	require.NoError(t, err)
	call := &workertask.WorkflowCall{
		Run: run, Workflow: "checkout", CodeVersion: "v2", IdempotencyKey: run.ID, Timeout: 10 * time.Second,
		MaxSteps: 100, Call: encoded,
	}
	var (
		got     *workertask.Result
		sendErr error
	)
	sends := tasks.New(t)
	sends.Go(func() { got, sendErr = sender.WorkflowDispatch(context.Background(), call) })

	assignment := current.waitFor(1)[0]
	assert.Equal(t, "checkout", assignment.GetWorkflowCall().GetWorkflow())
	assert.Equal(t, "v2", assignment.GetWorkflowCall().GetCodeVersion())
	assert.Equal(t, run.ClaimGeneration, assignment.GetClaimGeneration())
	answer := result(assignment, []byte(`{"total":3}`))
	answer.WorkflowOutcome = &workerv1.WorkflowOutcome{Outcome: "completed", Met: 1}
	current.sendResult(answer)
	sends.Wait()

	require.NoError(t, sendErr)
	require.NotNil(t, got)
	assert.Equal(t, workertask.StatusSuccess, got.Status)
	assert.JSONEq(t, `{"protocol":"1.0","outcome":"completed","met":1,"output":{"total":3}}`, string(got.Output))
	assert.Empty(t, old.assignments(), "a worker of another code version never gets the call")

	rows := r.tasks(run.ID)
	require.Len(t, rows, 1)
	assert.Equal(t, "w-v2", rows[0].WorkerID)
	assert.Equal(t, "g1", rows[0].GatewayID)
	assert.True(t, rows[0].Delivered)
	assert.Equal(t, string(domain.WorkerTaskStatusResultReceived), rows[0].Status)
	require.NoError(t, trace.See(gwtrace.Waits(1), gwtrace.Routes(1), gwtrace.Tasks(gwtrace.Task{
		Attempt: 1, Gateway: rows[0].GatewayID, State: gwtrace.Result, Delivered: rows[0].Delivered, Cancel: rows[0].Cancel,
	})))
	return trace
}
