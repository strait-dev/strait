package worker

import (
	"context"
	"errors"
	"testing"

	"strait/internal/deadletter"
	"strait/internal/domain"
	orcstore "strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Under drop_oldest the room a dead letter needs is made in the transaction of the move that
// writes it, so the move carries the limits and nothing is masked before it.
func TestDeadLetterMovesCarryTheTrim(t *testing.T) {
	t.Parallel()

	paths := []struct {
		name string
		end  func(ctx context.Context, exec *Executor, run *domain.JobRun, job *domain.Job)
	}{
		{name: "a failure with no attempt left", end: func(ctx context.Context, exec *Executor, run *domain.JobRun, job *domain.Job) {
			policy := executionPolicy{maxAttempts: run.Attempt, timeoutSecs: 30}
			exec.handleFailure(ctx, run, job, policy, errors.New("endpoint failed"), nil)
		}},
		{name: "a system failure", end: func(ctx context.Context, exec *Executor, run *domain.JobRun, _ *domain.Job) {
			exec.handleSystemFailure(ctx, run, "job not found")
		}},
		{name: "a refused run", end: func(ctx context.Context, exec *Executor, run *domain.JobRun, job *domain.Job) {
			exec.refuseRun(ctx, run, job, "endpoint is not allowed")
		}},
	}

	// full returns a queue already at its cap for the run of testRun.
	full := func(run *domain.JobRun) *fakeDLQStore {
		queue := newFakeDLQStore()
		queue.perJob[run.ProjectID+":"+run.JobID] = 2
		queue.perProject[run.ProjectID] = 2
		return queue
	}
	limits := func(policy deadletter.Policy) deadletter.Limits {
		return deadletter.Limits{MaxPerJob: 2, MaxPerProject: 9, Policy: policy}
	}

	for _, path := range paths {
		t.Run("RUNS-142 "+path.name+" trims the queue in the move", func(t *testing.T) {
			t.Parallel()
			run, job := testRun(3), testJob("http://localhost", 3, 30)
			plain, completions := &mockExecutorStore{}, &fakeCompletionStore{}
			exec := newCompletionTestExecutor(t, plain, completions)
			queue := full(run)
			exec.deadLetterCap = deadletter.NewCap(queue, limits(deadletter.DropOldest), nil)

			path.end(orcstore.WithRunClaim(context.Background(), run.ID, 4), exec, run, job)

			moves := completions.written()
			require.Len(t, moves, 1)
			assert.Equal(t, domain.RunStateDeadLetter, moves[0].To)
			assert.Equal(t, int64(4), moves[0].Claim)
			assert.Equal(t, domain.DLQLimits{MaxPerJob: 2, MaxPerProject: 9}, moves[0].DeadLetterLimits)
			assert.Empty(t, queue.masked, "nothing is hidden before the move")
			assert.Empty(t, plain.statusUpdates(), "the move is the only write")
			assert.Equal(t, domain.RunStateDeadLetter, run.Status)
		})

		t.Run("RUNS-142 "+path.name+" refused by a full queue carries no trim", func(t *testing.T) {
			t.Parallel()
			run, job := testRun(3), testJob("http://localhost", 3, 30)
			plain, completions := &mockExecutorStore{}, &fakeCompletionStore{}
			exec := newCompletionTestExecutor(t, plain, completions)
			exec.deadLetterCap = deadletter.NewCap(full(run), limits(deadletter.Reject), nil)

			path.end(context.Background(), exec, run, job)

			assert.Equal(t, domain.RunStateFailed, run.Status)
			for _, move := range completions.written() {
				assert.Zero(t, move.DeadLetterLimits)
			}
		})
	}

	t.Run("RUNS-142 without a database pool the room is made before the move", func(t *testing.T) {
		t.Parallel()
		run, plain := testRun(3), &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, plain, 0)
		queue := full(run)
		exec.deadLetterCap = deadletter.NewCap(queue, limits(deadletter.DropOldest), nil)

		exec.handleSystemFailure(context.Background(), run, "job not found")

		assert.Len(t, queue.masked, 1)
		require.Len(t, plain.statusUpdates(), 1)
		assert.Equal(t, domain.RunStateDeadLetter, plain.statusUpdates()[0].to)
	})
}

// A run refused before its call says so in the move that ends it, which is what keeps the store
// from charging the claim.
func TestRefusedRunSaysItMadeNoCall(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-146 a refused run ends with a claim that made no call", func(t *testing.T) {
		t.Parallel()
		run, job := testRun(1), testJob("http://localhost", 3, 30)
		plain := &mockExecutorStore{}
		exec := newCompletionTestExecutor(t, plain, &fakeCompletionStore{})

		exec.refuseRun(context.Background(), run, job, "budget is spent")

		updates := plain.statusUpdates()
		require.Len(t, updates, 1)
		assert.Equal(t, true, updates[0].fields["no_call"])
	})
}
