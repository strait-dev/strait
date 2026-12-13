//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// inFlight reports an assignment as a worker does that connects again.
func inFlight(a *workerv1.TaskAssignment, status string) *workerv1.InFlightTask {
	return &workerv1.InFlightTask{
		RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), ClaimGeneration: a.GetClaimGeneration(),
		Status: status,
	}
}

// start has an engine send a new run to the worker and returns the call.
func (p *plane) start() *workerv1.TaskAssignment {
	p.t.Helper()
	before := len(p.worker.assignments())
	run := p.run()
	p.background(func(ctx context.Context) { _, _ = p.send(ctx, run, p.job) })
	return p.worker.waitFor(before + 1)[before]
}

// foreignCall is an open call of a worker of another project.
func (p *plane) foreignCall() *workerv1.TaskAssignment {
	p.t.Helper()
	other := &routing{t: p.t, env: p.env, q: p.q, projectID: testutil.ID("other-" + uuid.NewString())}
	require.NoError(p.t, p.q.CreateProject(context.Background(), &domain.Project{ID: other.projectID, OrgID: "org-2", Name: "other"}))
	other.job = testutil.MustCreateJob(p.t, context.Background(), p.q, &testutil.JobOpts{ProjectID: &other.projectID})
	require.NoError(p.t, p.q.RegisterWorker(context.Background(), &domain.Worker{
		ID: "w1", ProjectID: other.projectID, Status: wordActive, QueueName: wordDefault, GatewayID: "another-gateway",
	}))
	return callTo(other.addressed(1, "w1", "another-gateway", "another-engine")[0])
}

// neighborCall is an open call of another worker of the same project.
func (p *plane) neighborCall() *workerv1.TaskAssignment {
	p.t.Helper()
	require.NoError(p.t, p.q.RegisterWorker(context.Background(), &domain.Worker{
		ID: "w2", ProjectID: p.projectID, Status: wordActive, QueueName: wordDefault, GatewayID: "another-gateway",
	}))
	return callTo(p.addressed(1, "w2", "another-gateway", "another-engine")[0])
}

func callTo(task *domain.WorkerTask) *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{RunId: publicRunID(task.RunID), AssignmentId: task.ID, Attempt: int32(task.Attempt)}
}

// inventedCall names nothing that exists.
func inventedCall() *workerv1.TaskAssignment {
	return &workerv1.TaskAssignment{
		RunId: publicRunID(uuid.Must(uuid.NewV7()).String()), AssignmentId: uuid.Must(uuid.NewV7()).String(), Attempt: 1,
	}
}

func TestStaleAssignment(t *testing.T) {
	for name, start := range planes {
		t.Run("PROTO-053 a worker is told that its answer was dropped, and not why, "+name, func(t *testing.T) {
			p := start(t)
			answered := p.start()
			p.worker.sendResult(result(answered, []byte(`1`)))
			require.Eventually(t, func() bool { return p.tasks(internalRunID(answered.GetRunId()))[0].Status != "assigned" },
				5*time.Second, 5*time.Millisecond)
			require.Empty(t, p.worker.refusals(), "an answer that is taken gets none")

			stale := []*workerv1.TaskAssignment{answered, inventedCall(), p.foreignCall(), p.neighborCall()}
			for _, a := range stale {
				p.worker.sendResult(result(a, []byte(`{"secret":"CANARY"}`)))
			}
			require.Eventually(t, func() bool { return len(p.worker.refusals()) >= len(stale) }, 10*time.Second, 5*time.Millisecond,
				"got %v", p.worker.refusals())
			// Results are stored side by side, so the refusals come in any order.
			want, told := map[string]string{}, map[string]string{}
			for _, a := range stale {
				want[a.GetAssignmentId()] = a.GetRunId()
			}
			for _, refusal := range p.worker.refusals() {
				told[refusal.GetAssignmentId()] = refusal.GetRunId()
				assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_STALE_ASSIGNMENT, refusal.GetCode())
				assert.Equal(t, p.worker.refusals()[0].GetMessage(), refusal.GetMessage(), "one text, whatever the reason")
				assert.NotContains(t, refusal.String(), "CANARY")
			}
			assert.Equal(t, want, told)

			// The stream is still the first one, and takes the next call.
			got := p.dispatch(func(a *workerv1.TaskAssignment) { p.worker.sendResult(result(a, []byte(`1`))) })
			assert.True(t, got.Succeeded())
		})

		t.Run("PROTO-054 a worker that connects again is told to stop the calls that are closed, "+name, func(t *testing.T) {
			p := start(t)
			ended, goesOn := p.start(), p.start()
			_, err := p.env.DB.Pool.Exec(t.Context(),
				`UPDATE worker_tasks SET status = 'failed', finished_at = now() WHERE id = $1`, ended.GetAssignmentId())
			require.NoError(t, err)
			closed := []*workerv1.TaskAssignment{ended, inventedCall(), p.foreignCall(), p.neighborCall()}
			reports := []*workerv1.InFlightTask{inFlight(goesOn, "running")}
			for _, a := range closed {
				reports = append(reports, inFlight(a, "running"))
			}

			again := p.gateway.connect("w1", workerOptions{slots: 6, used: 5, work: neverAnswers, inFlight: reports})
			require.Eventually(t, func() bool { return len(again.told()) >= len(closed) }, 10*time.Second, 5*time.Millisecond)
			for i, cancel := range again.told() {
				assert.Equal(t, closed[i].GetRunId(), cancel.GetRunId())
				assert.Equal(t, closed[i].GetAssignmentId(), cancel.GetAssignmentId())
				assert.Equal(t, again.told()[0].GetReason(), cancel.GetReason(), "one text, whatever the reason")
			}
			require.Len(t, again.told(), len(closed), "the open call goes on")
			assert.Empty(t, again.refusals())
			require.Len(t, p.gateway.server.registry.Snapshot(), 1)
			assert.EqualValues(t, 5, p.gateway.server.registry.Snapshot()[0].SlotsAvailable,
				"a stopped call gives its slot back, and the open one keeps its own")

			p.worker = again
			again.sendResult(result(goesOn, []byte(`{"kept":true}`)))
			require.Eventually(t, func() bool { return p.tasks(internalRunID(goesOn.GetRunId()))[0].Status != "assigned" },
				5*time.Second, 5*time.Millisecond)
			got := p.dispatch(func(a *workerv1.TaskAssignment) { again.sendResult(result(a, []byte(`1`))) })
			assert.True(t, got.Succeeded())
			assert.Empty(t, again.refusals())
		})

		t.Run("PROTO-054 an answer that comes with the registration to a closed call is refused, not canceled, "+name, func(t *testing.T) {
			p := start(t)
			stale := inventedCall()
			again := p.gateway.connect("w1", workerOptions{slots: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{inFlight(stale, "failed")}})
			require.Eventually(t, func() bool { return len(again.refusals()) == 1 }, 5*time.Second, 5*time.Millisecond)
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_STALE_ASSIGNMENT, again.refusals()[0].GetCode())
			assert.Equal(t, stale.GetAssignmentId(), again.refusals()[0].GetAssignmentId())
			assert.Empty(t, again.told())
		})
	}
}
