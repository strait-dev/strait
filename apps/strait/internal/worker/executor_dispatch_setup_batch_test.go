//nolint:testifylint,nilnil // setup cases compare exact values; test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
)

// TestDISP172_BatchedEndpointGuardRead covers the one-round-trip guard read:
// cache hits skip it, missing health uses the healthy default, a failure falls
// back to the separate reads, and a probe is still claimed and never cached.
func TestDISP172_BatchedEndpointGuardRead(t *testing.T) {
	t.Parallel()

	t.Run("DISP-172 one read gathers circuit, health and adaptive stats", func(t *testing.T) {
		t.Parallel()
		var batchReads, separateReads atomic.Int32
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				_ context.Context, endpointKey string, _ time.Time, projectID, jobID string, _ time.Time,
			) (store.EndpointDispatchRead, error) {
				batchReads.Add(1)
				assert.Equal(t, "proj-1", projectID)
				assert.Equal(t, "job-1", jobID)
				return store.EndpointDispatchRead{
					CircuitAllowed: true,
					HealthScore:    &domain.EndpointHealthScore{EndpointURL: endpointKey, HealthScore: 80},
					JobHealth:      &store.JobHealthStats{P95DurationSecs: 4},
				}, nil
			},
			canDispatchFn: func(context.Context, string, time.Time) (bool, *time.Time, error) {
				separateReads.Add(1)
				return true, nil, nil
			},
			getEndpointHealthScoreFn: func(context.Context, string) (*domain.EndpointHealthScore, error) {
				separateReads.Add(1)
				return nil, nil
			},
			getJobHealthStatsFn: func(context.Context, string, time.Time) (*store.JobHealthStats, error) {
				separateReads.Add(1)
				return nil, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st, AdaptiveTimeoutEnabled: true})
		job := testJob("https://example.com/dispatch", 3, 30)

		got := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{timeoutSecs: 30})

		assert.True(t, got.circuitAllowed)
		assert.True(t, got.healthAllowed)
		require.NotNil(t, got.healthScore)
		assert.Equal(t, 80.0, got.healthScore.HealthScore)
		require.NotNil(t, got.adaptiveStats)
		assert.Equal(t, 4.0, got.adaptiveStats.P95DurationSecs)
		assert.EqualValues(t, 1, batchReads.Load())
		assert.Zero(t, separateReads.Load())
	})

	t.Run("DISP-172 cache hit skips the batched read", func(t *testing.T) {
		t.Parallel()
		var batchReads atomic.Int32
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				context.Context, string, time.Time, string, string, time.Time,
			) (store.EndpointDispatchRead, error) {
				batchReads.Add(1)
				return store.EndpointDispatchRead{
					CircuitAllowed: true,
					HealthScore:    &domain.EndpointHealthScore{HealthScore: 100},
				}, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey:         testRunTokenKey,
			Store:                 st,
			EndpointGuardCacheTTL: time.Minute,
		})
		job := testJob("https://example.com/dispatch", 3, 30)

		first := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		second := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.True(t, first.circuitAllowed)
		assert.True(t, first.healthAllowed)
		assert.True(t, second.circuitAllowed)
		assert.True(t, second.healthAllowed)
		assert.EqualValues(t, 1, batchReads.Load())
	})

	t.Run("DISP-172 missing health row uses the healthy default", func(t *testing.T) {
		t.Parallel()
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				_ context.Context, _ string, _ time.Time, _, _ string, _ time.Time,
			) (store.EndpointDispatchRead, error) {
				return store.EndpointDispatchRead{CircuitAllowed: true}, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)

		got := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		require.NotNil(t, got.healthScore)
		assert.Equal(t, 100.0, got.healthScore.HealthScore)
		assert.Equal(t, dispatch.EndpointKey(job.ProjectID, job.EnvironmentID, job.EndpointURL), got.healthScore.EndpointURL)
		assert.True(t, got.healthAllowed)
		assert.NoError(t, got.healthErr)
	})

	t.Run("DISP-172 a failed batch falls back to separate reads with their own errors", func(t *testing.T) {
		t.Parallel()
		circuitErr := errors.New("circuit read failed")
		healthErr := errors.New("health read failed")
		var batchReads, circuitReads, healthReads atomic.Int32
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				context.Context, string, time.Time, string, string, time.Time,
			) (store.EndpointDispatchRead, error) {
				batchReads.Add(1)
				return store.EndpointDispatchRead{}, errors.New("batch failed")
			},
			canDispatchFn: func(context.Context, string, time.Time) (bool, *time.Time, error) {
				circuitReads.Add(1)
				return false, nil, circuitErr
			},
			getEndpointHealthScoreFn: func(context.Context, string) (*domain.EndpointHealthScore, error) {
				healthReads.Add(1)
				return nil, healthErr
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)

		got := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		require.ErrorIs(t, got.circuitErr, circuitErr)
		require.ErrorIs(t, got.healthErr, healthErr)
		assert.EqualValues(t, 1, batchReads.Load())
		assert.EqualValues(t, 1, circuitReads.Load())
		assert.EqualValues(t, 1, healthReads.Load())
	})

	t.Run("DISP-172 a failed batch keeps health fail-open", func(t *testing.T) {
		t.Parallel()
		healthErr := errors.New("health read failed")
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				context.Context, string, time.Time, string, string, time.Time,
			) (store.EndpointDispatchRead, error) {
				return store.EndpointDispatchRead{}, errors.New("batch failed")
			},
			getEndpointHealthScoreFn: func(context.Context, string) (*domain.EndpointHealthScore, error) {
				return nil, healthErr
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)

		got := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.True(t, got.circuitAllowed)
		require.ErrorIs(t, got.healthErr, healthErr)
	})

	t.Run("DISP-172 a batched unhealthy answer still claims one probe and is not cached", func(t *testing.T) {
		t.Parallel()
		var claims atomic.Int32
		st := &mockExecutorStore{
			readEndpointDispatchFn: func(
				_ context.Context, endpointKey string, _ time.Time, _, _ string, _ time.Time,
			) (store.EndpointDispatchRead, error) {
				return store.EndpointDispatchRead{
					CircuitAllowed: true,
					HealthScore:    unhealthyScore(endpointKey),
				}, nil
			},
			claimHealthProbeFn: func(context.Context, string, time.Duration) (bool, error) {
				return claims.Add(1) == 1, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey:         testRunTokenKey,
			Store:                 st,
			EndpointGuardCacheTTL: time.Minute,
		})
		job := testJob("https://example.com/dispatch", 3, 30)

		first := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})
		second := exec.prefetchDispatchGuards(context.Background(), job, executionPolicy{})

		assert.True(t, first.healthAllowed)
		assert.True(t, first.healthProbe)
		assert.False(t, second.healthAllowed)
		assert.EqualValues(t, 2, claims.Load())
	})
}

// TestDISP173_BatchedDispatchHeaderInputs covers the one-round-trip header
// read and the per-execution cache boundaries: first attempts skip checkpoints,
// missing checkpoints are remembered for the execution, retries share one read,
// a failed batch keeps the separate error handling, and a new execution reads
// its own checkpoint.
func TestDISP173_BatchedDispatchHeaderInputs(t *testing.T) {
	t.Parallel()

	t.Run("DISP-173 attempt one reads secrets once and caches by execution and job", func(t *testing.T) {
		t.Parallel()
		var batchReads atomic.Int32
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				_ context.Context, _ store.ProjectScope, jobID, environment string, _ store.ProjectScope, runID string,
			) (store.DispatchHeaderRead, error) {
				batchReads.Add(1)
				assert.Equal(t, "job-1", jobID)
				assert.Equal(t, "env-1", environment)
				assert.Empty(t, runID)
				return store.DispatchHeaderRead{
					Secrets: []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}},
				}, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		job.EnvironmentID = "env-1"
		run := testRun(1)
		ctx := withDispatchCache(context.Background())

		first, err := exec.dispatchInputs(ctx, job, run)
		require.NoError(t, err)
		require.Len(t, first.secrets, 1)
		assert.Nil(t, first.checkpoint)

		second, err := exec.dispatchInputs(ctx, job, run)
		require.NoError(t, err)
		require.Len(t, second.secrets, 1)
		assert.EqualValues(t, 1, batchReads.Load())

		nextExecution := withDispatchCache(context.Background())
		third, err := exec.dispatchInputs(nextExecution, job, run)
		require.NoError(t, err)
		require.Len(t, third.secrets, 1)
		assert.EqualValues(t, 1, batchReads.Load(), "the job cache serves the next execution inside its ttl")
	})

	t.Run("DISP-173 retry reads checkpoint with secrets and remembers a missing one", func(t *testing.T) {
		t.Parallel()
		var batchReads, checkpointReads atomic.Int32
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				_ context.Context, _ store.ProjectScope, _, _ string, _ store.ProjectScope, runID string,
			) (store.DispatchHeaderRead, error) {
				batchReads.Add(1)
				assert.Equal(t, "run-1", runID)
				return store.DispatchHeaderRead{
					Secrets:          []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}},
					CheckpointLoaded: true,
				}, nil
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				checkpointReads.Add(1)
				return nil, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		run := testRun(2)
		ctx := withDispatchCache(context.Background())

		first, err := exec.dispatchInputs(ctx, job, run)
		require.NoError(t, err)
		assert.Nil(t, first.checkpoint)
		assert.EqualValues(t, 1, batchReads.Load())

		second, err := exec.dispatchInputs(ctx, job, run)
		require.NoError(t, err)
		assert.Nil(t, second.checkpoint)
		assert.EqualValues(t, 1, batchReads.Load(), "the fallback reuses the missing checkpoint decision")
		assert.Zero(t, checkpointReads.Load())

		nextExecution := withDispatchCache(context.Background())
		third, err := exec.dispatchInputs(nextExecution, job, run)
		require.NoError(t, err)
		assert.Nil(t, third.checkpoint)
		assert.EqualValues(t, 1, batchReads.Load())
		assert.EqualValues(t, 1, checkpointReads.Load(), "a new execution reads its checkpoint again")
	})

	t.Run("DISP-173 retry checkpoint is shared by the fallback headers", func(t *testing.T) {
		t.Parallel()
		var batchReads atomic.Int32
		cp := &domain.RunCheckpoint{ID: "cp-1", RunID: "run-1"}
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				_ context.Context, _ store.ProjectScope, _, _ string, _ store.ProjectScope, _ string,
			) (store.DispatchHeaderRead, error) {
				batchReads.Add(1)
				return store.DispatchHeaderRead{
					Secrets:          []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}},
					Checkpoint:       cp,
					CheckpointLoaded: true,
				}, nil
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				require.FailNow(t, "the cached checkpoint must be used")
				return nil, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		run := testRun(2)
		ctx := withDispatchCache(context.Background())

		inputs, err := exec.dispatchInputs(ctx, job, run)
		require.NoError(t, err)
		require.NotNil(t, inputs.checkpoint)
		assert.Equal(t, "cp-1", inputs.checkpoint.ID)

		headers, err := exec.dispatchHeaders(ctx, job, run)
		require.NoError(t, err)
		assert.Contains(t, headers, "X-Secret-TOKEN")
		assert.EqualValues(t, 1, batchReads.Load())
	})

	t.Run("DISP-173 a failed batch falls back to the separate reads", func(t *testing.T) {
		t.Parallel()
		var batchReads, secretReads, checkpointReads atomic.Int32
		cp := &domain.RunCheckpoint{ID: "cp-1", RunID: "run-1"}
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				context.Context, store.ProjectScope, string, string, store.ProjectScope, string,
			) (store.DispatchHeaderRead, error) {
				batchReads.Add(1)
				return store.DispatchHeaderRead{}, errors.New("batch failed")
			},
			listSecretsFn: func(context.Context, string, string) ([]domain.JobSecret, error) {
				secretReads.Add(1)
				return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}}, nil
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				checkpointReads.Add(1)
				return cp, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		ctx := withDispatchCache(context.Background())

		inputs, err := exec.dispatchInputs(ctx, job, testRun(2))
		require.NoError(t, err)
		require.Len(t, inputs.secrets, 1)
		require.NotNil(t, inputs.checkpoint)
		assert.Equal(t, "cp-1", inputs.checkpoint.ID)
		assert.EqualValues(t, 1, batchReads.Load())
		assert.EqualValues(t, 1, secretReads.Load())
		assert.EqualValues(t, 1, checkpointReads.Load())

		_, err = exec.dispatchInputs(ctx, job, testRun(2))
		require.NoError(t, err)
		assert.EqualValues(t, 1, secretReads.Load())
		assert.EqualValues(t, 1, checkpointReads.Load())
	})

	t.Run("DISP-173 a failed batch keeps the deleted project setup failure and still reads the checkpoint", func(t *testing.T) {
		t.Parallel()
		var checkpointReads atomic.Int32
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				context.Context, store.ProjectScope, string, string, store.ProjectScope, string,
			) (store.DispatchHeaderRead, error) {
				return store.DispatchHeaderRead{}, errors.New("batch failed")
			},
			listSecretsFn: func(context.Context, string, string) ([]domain.JobSecret, error) {
				return nil, store.ErrProjectDeleted
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				checkpointReads.Add(1)
				return nil, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)

		_, err := exec.dispatchInputs(withDispatchCache(context.Background()), job, testRun(2))

		var setupErr *dispatch.SetupError
		require.ErrorAs(t, err, &setupErr)
		assert.True(t, setupErr.Permanent)
		assert.EqualValues(t, 1, checkpointReads.Load())
	})

	t.Run("DISP-173 a checkpoint read error is ignored and not cached", func(t *testing.T) {
		t.Parallel()
		var checkpointReads atomic.Int32
		cp := &domain.RunCheckpoint{ID: "cp-1", RunID: "run-1"}
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				context.Context, store.ProjectScope, string, string, store.ProjectScope, string,
			) (store.DispatchHeaderRead, error) {
				return store.DispatchHeaderRead{}, errors.New("batch failed")
			},
			listSecretsFn: func(context.Context, string, string) ([]domain.JobSecret, error) {
				return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}}, nil
			},
			getLatestCheckpointFn: func(context.Context, string) (*domain.RunCheckpoint, error) {
				if checkpointReads.Add(1) == 1 {
					return nil, errors.New("checkpoint store down")
				}
				return cp, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		ctx := withDispatchCache(context.Background())

		first, err := exec.dispatchInputs(ctx, job, testRun(2))
		require.NoError(t, err)
		assert.Nil(t, first.checkpoint)

		second, err := exec.dispatchInputs(ctx, job, testRun(2))
		require.NoError(t, err)
		require.NotNil(t, second.checkpoint)
		assert.Equal(t, "cp-1", second.checkpoint.ID)
		assert.EqualValues(t, 2, checkpointReads.Load())
	})

	t.Run("DISP-173 checkpoints are keyed by run", func(t *testing.T) {
		t.Parallel()
		var checkpointReads atomic.Int32
		st := &mockExecutorStore{
			readDispatchHeaderInputsFn: func(
				_ context.Context, _ store.ProjectScope, _, _ string, _ store.ProjectScope, runID string,
			) (store.DispatchHeaderRead, error) {
				return store.DispatchHeaderRead{
					Secrets:          []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v1"))}},
					Checkpoint:       &domain.RunCheckpoint{ID: "cp-" + runID, RunID: runID},
					CheckpointLoaded: true,
				}, nil
			},
			getLatestCheckpointFn: func(_ context.Context, runID string) (*domain.RunCheckpoint, error) {
				checkpointReads.Add(1)
				return &domain.RunCheckpoint{ID: "cp-" + runID, RunID: runID}, nil
			},
		}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: st})
		job := testJob("https://example.com/dispatch", 3, 30)
		ctx := withDispatchCache(context.Background())

		first, err := exec.dispatchInputs(ctx, job, testRun(2))
		require.NoError(t, err)
		require.NotNil(t, first.checkpoint)
		assert.Equal(t, "cp-run-1", first.checkpoint.ID)

		other := testRun(2)
		other.ID = "run-2"
		second, err := exec.dispatchInputs(ctx, job, other)
		require.NoError(t, err)
		require.NotNil(t, second.checkpoint)
		assert.Equal(t, "cp-run-2", second.checkpoint.ID)
		assert.EqualValues(t, 1, checkpointReads.Load())
	})
}
