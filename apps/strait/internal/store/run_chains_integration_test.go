//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const chainLease = time.Minute

var chainSystem = store.NewSystemScope("run-chains-test")

// chainingJob creates a job of its own project and changes it before it is stored.
func chainingJob(t *testing.T, ctx context.Context, q *store.Queries, configure func(*domain.Job)) *domain.Job {
	t.Helper()
	job := baseJob(newID(), testutil.ID("project-run-chains-"+newID()))
	if configure != nil {
		configure(job)
	}
	require.NoError(t, q.CreateJob(ctx, job))
	return job
}

func endRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, state domain.RunStateName) *domain.JobRun {
	t.Helper()
	run := testutil.BuildRun(job, nil)
	require.NoError(t, q.CreateRun(ctx, run))
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now().UTC()}))
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, state, endedFields(state)))
	return run
}

func endedFields(state domain.RunStateName) map[string]any {
	fields := map[string]any{"finished_at": time.Now().UTC()}
	if state == domain.RunStateFailed || state == domain.RunStateDeadLetter {
		fields["failure_reason"] = domain.FailureReasonJobError
	}
	return fields
}

func claimChains(t *testing.T, ctx context.Context, q *store.Queries) []store.RunChain {
	t.Helper()
	chains, err := q.ClaimRunChains(ctx, chainSystem, 100, chainLease)
	require.NoError(t, err)
	return chains
}

func chainedRunIDs(chains []store.RunChain) []string {
	ids := make([]string, 0, len(chains))
	for _, chain := range chains {
		ids = append(ids, chain.RunID)
	}
	return ids
}

func TestRunEndWritesItsChain(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	onComplete := func(j *domain.Job) { j.OnCompleteTriggerJob = "next" }
	onFailure := func(j *domain.Job) { j.OnFailureTriggerWorkflow = "cleanup" }
	cases := []struct {
		name      string
		configure func(*domain.Job)
		state     domain.RunStateName
		chains    bool
	}{
		{"a completed run of a job that chains on completion", onComplete, domain.RunStateCompleted, true},
		{"a failed run of a job that chains on failure", onFailure, domain.RunStateFailed, true},
		{"a timed out run of a job that chains on failure", onFailure, domain.RunStateTimedOut, true},
		{"a dead-lettered run of a job that chains on failure", onFailure, domain.RunStateDeadLetter, true},
		{"a completed run of a job that chains only on failure", onFailure, domain.RunStateCompleted, false},
		{"a failed run of a job that chains only on completion", onComplete, domain.RunStateFailed, false},
		{"a canceled run", onFailure, domain.RunStateCanceled, false},
		{"a completed run of a job that chains to nothing", nil, domain.RunStateCompleted, false},
	}
	for _, tc := range cases {
		t.Run("RUNS-266 "+tc.name, func(t *testing.T) {
			mustClean(t, ctx)
			run := endRun(t, ctx, q, chainingJob(t, ctx, q, tc.configure), tc.state)

			chains := claimChains(t, ctx, q)

			if !tc.chains {
				assert.Empty(t, chains)
				return
			}
			require.Equal(t, []string{run.ID}, chainedRunIDs(chains))
			assert.Equal(t, run.ProjectID, chains[0].ProjectID)
			assert.Equal(t, 1, chains[0].Attempts)
		})
	}

	t.Run("RUNS-266 a run chains by the version of the job it was created from", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainingJob(t, ctx, q, onComplete)
		run := testutil.BuildRun(job, nil)
		require.NoError(t, q.CreateRun(ctx, run))
		job.OnCompleteTriggerJob = ""
		require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": time.Now().UTC()}))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now().UTC()}))

		assert.Equal(t, []string{run.ID}, chainedRunIDs(claimChains(t, ctx, q)))
	})

	t.Run("RUNS-266 a batch of moves writes a chain for each run whose job chains from its state", func(t *testing.T) {
		mustClean(t, ctx)
		jobs := []*domain.Job{
			chainingJob(t, ctx, q, onComplete),
			chainingJob(t, ctx, q, onFailure),
			chainingJob(t, ctx, q, nil),
		}
		states := []domain.RunStateName{domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateCompleted}
		moves := make([]store.RunMove, 0, len(jobs))
		for i, job := range jobs {
			run := testutil.BuildRun(job, nil)
			require.NoError(t, q.CreateRun(ctx, run))
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
				map[string]any{"started_at": time.Now().UTC()}))
			moves = append(moves, store.RunMove{
				RunID: run.ID, From: domain.RunStateRunning, To: states[i], Fields: endedFields(states[i]),
			})
		}

		results, err := q.MoveRuns(ctx, moves)

		require.NoError(t, err)
		require.Equal(t, []error{nil, nil, nil}, results)
		assert.ElementsMatch(t, []string{moves[0].RunID, moves[1].RunID}, chainedRunIDs(claimChains(t, ctx, q)))
	})

	t.Run("RUNS-266 a move that rolls back leaves no chain", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainingJob(t, ctx, q, onComplete)
		run := testutil.BuildRun(job, nil)
		require.NoError(t, q.CreateRun(ctx, run))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": time.Now().UTC()}))

		err := q.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			require.NoError(t, store.New(tx).UpdateRunStatus(txCtx, run.ID, domain.RunStateRunning,
				domain.RunStateCompleted, map[string]any{"finished_at": time.Now().UTC()}))
			return assert.AnError
		})

		require.ErrorIs(t, err, assert.AnError)
		assert.Empty(t, claimChains(t, ctx, q))
	})
}

func TestRunChainClaims(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	onFailure := func(j *domain.Job) { j.OnFailureTriggerJob = "cleanup" }

	t.Run("RUNS-266 a claimed chain is not claimed again while its lease holds", func(t *testing.T) {
		mustClean(t, ctx)
		endRun(t, ctx, q, chainingJob(t, ctx, q, onFailure), domain.RunStateFailed)
		require.Len(t, claimChains(t, ctx, q), 1)

		assert.Empty(t, claimChains(t, ctx, q))
	})

	t.Run("RUNS-266 two claimers at once get each chain once", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainingJob(t, ctx, q, onFailure)
		want := make([]string, 0, 40)
		for range 40 {
			want = append(want, endRun(t, ctx, q, job, domain.RunStateFailed).ID)
		}

		claimed := make(chan []store.RunChain, 4)
		var group conc.WaitGroup
		for range cap(claimed) {
			group.Go(func() {
				chains, err := q.ClaimRunChains(ctx, chainSystem, 100, chainLease)
				assert.NoError(t, err)
				claimed <- chains
			})
		}
		group.Wait()
		close(claimed)

		var got []string
		for chains := range claimed {
			got = append(got, chainedRunIDs(chains)...)
		}
		assert.ElementsMatch(t, want, got)
	})

	t.Run("RUNS-266 a retried chain comes due after its backoff and counts its attempts", func(t *testing.T) {
		mustClean(t, ctx)
		endRun(t, ctx, q, chainingJob(t, ctx, q, onFailure), domain.RunStateFailed)
		first := claimChains(t, ctx, q)
		require.Len(t, first, 1)

		require.NoError(t, q.RetryRunChain(ctx, chainSystem, first[0], time.Hour, "no database"))
		assert.Empty(t, claimChains(t, ctx, q))
		require.NoError(t, q.RetryRunChain(ctx, chainSystem, first[0], 0, "no database"))

		second := claimChains(t, ctx, q)
		require.Len(t, second, 1)
		assert.Equal(t, 2, second[0].Attempts)
	})

	t.Run("RUNS-266 a finished chain is gone", func(t *testing.T) {
		mustClean(t, ctx)
		endRun(t, ctx, q, chainingJob(t, ctx, q, onFailure), domain.RunStateFailed)
		chains, err := q.ClaimRunChains(ctx, chainSystem, 100, 0)
		require.NoError(t, err)
		require.Len(t, chains, 1)

		require.NoError(t, q.FinishRunChain(ctx, chainSystem, chains[0]))

		assert.Empty(t, claimChains(t, ctx, q))
	})

	t.Run("RUNS-266 finishing an old claim keeps the chain of a later end", func(t *testing.T) {
		mustClean(t, ctx)
		run := endRun(t, ctx, q, chainingJob(t, ctx, q, onFailure), domain.RunStateDeadLetter)
		old := claimChains(t, ctx, q)
		require.Len(t, old, 1)

		// A replay takes the run up again, and it ends once more while the first claim is held.
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'running', finished_at = NULL, failure_reason = NULL WHERE id = $1`, run.ID)
		require.NoError(t, err)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateFailed,
			endedFields(domain.RunStateFailed)))
		require.NoError(t, q.FinishRunChain(ctx, chainSystem, old[0]))

		later := claimChains(t, ctx, q)
		require.Len(t, later, 1)
		assert.Greater(t, later[0].Generation, old[0].Generation)
		assert.Equal(t, 1, later[0].Attempts)
	})
}

// BenchmarkRunEndMove measures the statement that ends a run, which also writes
// the run's chain when its job has one.
func BenchmarkRunEndMove(b *testing.B) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	for _, bench := range []struct {
		name       string
		onComplete string
	}{
		{name: "job_without_chain"},
		{name: "job_with_chain", onComplete: "next"},
	} {
		b.Run(bench.name, func(b *testing.B) {
			job := baseJob(newID(), testutil.ID("project-run-end-bench-"+newID()))
			job.OnCompleteTriggerJob = bench.onComplete
			require.NoError(b, q.CreateJob(ctx, job))
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				run := testutil.BuildRun(job, nil)
				require.NoError(b, q.CreateRun(ctx, run))
				require.NoError(b, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
					map[string]any{"started_at": time.Now().UTC()}))
				b.StartTimer()
				require.NoError(b, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
					endedFields(domain.RunStateCompleted)))
			}
		})
	}
}
