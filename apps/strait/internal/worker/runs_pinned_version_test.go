package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func pinnedVersionExecutor(t *testing.T, current *domain.Job, versions map[int]*domain.Job) (*Executor, *atomic.Int64) {
	t.Helper()
	var versionLoads atomic.Int64
	mockStore := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return current, nil
		},
		getJobAtVersionFn: func(_ context.Context, _ string, version int) (*domain.Job, error) {
			versionLoads.Add(1)
			return versions[version], nil
		},
	}
	return &Executor{
		store:           mockStore,
		jobCache:        newTestJobCache(t, time.Minute),
		jobVersionCache: newTierVersionedJobCache(time.Minute, workerCacheDeps{}),
	}, &versionLoads
}

func TestRunsPinnedVersionSurvivesWarmCacheAndRollback(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-218 a warm cache of the current job never serves a pinned run another version", func(t *testing.T) {
		t.Parallel()
		current := &domain.Job{ID: "job-1", Version: 3, VersionPolicy: domain.VersionPolicyPin, EndpointURL: "https://v3.example.com"}
		versions := map[int]*domain.Job{
			2: {ID: "job-1", Version: 2, VersionPolicy: domain.VersionPolicyPin, EndpointURL: "https://v2.example.com"},
			3: current,
		}
		e, loads := pinnedVersionExecutor(t, current, versions)
		ctx := context.Background()

		require.NoError(t, e.jobCache.Set(ctx, "job-1", current), "the cache already holds the current version")

		pinned := &domain.JobRun{ProjectID: testProjectID, ID: "run-pinned", JobID: "job-1", JobVersion: 2}
		job, err := e.resolveJobForRun(ctx, pinned)
		require.NoError(t, err)
		assert.Equal(t, 2, job.Version)
		assert.Equal(t, "https://v2.example.com", job.EndpointURL, "the pinned run reads its own version")
		assert.Equal(t, 2, pinned.JobVersion, "the run keeps its pin")

		onCurrent := &domain.JobRun{ProjectID: testProjectID, ID: "run-current", JobID: "job-1", JobVersion: 3}
		job, err = e.resolveJobForRun(ctx, onCurrent)
		require.NoError(t, err)
		assert.Equal(t, 3, job.Version)
		assert.Equal(t, int64(1), loads.Load(), "a run on the current version needs no version lookup")

		require.NoError(t, e.jobCache.Delete(ctx, "job-1"))
		_, err = e.jobCache.Get(ctx, "job-1")
		assert.Error(t, err, "an invalidation removes the cache entry")
	})

	t.Run("RUNS-226 a rollback that republishes older settings does not move runs pinned before it", func(t *testing.T) {
		t.Parallel()
		// Version 4 is the rollback: it carries the settings of version 2.
		rolledBack := &domain.Job{ID: "job-1", Version: 4, VersionPolicy: domain.VersionPolicyPin, EndpointURL: "https://v2.example.com"}
		versions := map[int]*domain.Job{
			2: {ID: "job-1", Version: 2, VersionPolicy: domain.VersionPolicyPin, EndpointURL: "https://v2.example.com"},
			3: {ID: "job-1", Version: 3, VersionPolicy: domain.VersionPolicyPin, EndpointURL: "https://v3.example.com"},
			4: rolledBack,
		}
		e, _ := pinnedVersionExecutor(t, rolledBack, versions)
		ctx := context.Background()

		startedOnCanary := &domain.JobRun{ProjectID: testProjectID, ID: "run-canary", JobID: "job-1", JobVersion: 3}
		job, err := e.resolveJobForRun(ctx, startedOnCanary)
		require.NoError(t, err)
		assert.Equal(t, 3, job.Version, "a run started on the canary version finishes on it")
		assert.Equal(t, "https://v3.example.com", job.EndpointURL)
		assert.Equal(t, 3, startedOnCanary.JobVersion)

		startedBefore := &domain.JobRun{ProjectID: testProjectID, ID: "run-before", JobID: "job-1", JobVersion: 2}
		job, err = e.resolveJobForRun(ctx, startedBefore)
		require.NoError(t, err)
		assert.Equal(t, 2, job.Version)
	})
}
