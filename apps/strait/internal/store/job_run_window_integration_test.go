//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// runSample is a run of a job that ended, for run_stats.
func runSample(job *domain.Job, createdAt time.Time, state domain.RunStateName, secs float64) store.JobRunSample {
	return store.JobRunSample{
		ProjectID: job.ProjectID, JobID: job.ID, CreatedAt: createdAt, State: state,
		Duration: new(time.Duration(secs * float64(time.Second))),
	}
}

func TestJobRunWindows(t *testing.T) {
	ctx := context.Background()
	system := store.NewSystemScope("job-window-test")
	mustClean(t, ctx)
	// The store has the role of the binary: the reads cross projects under a system scope.
	q := mustStore(t)
	now := time.Now()
	since := now.Add(-time.Hour).Truncate(5 * time.Minute)

	newJob := func(name string) *domain.Job {
		projectID := testutil.ID("job-window-" + name)
		require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: testutil.ID("job-window-org"), Name: name}))
		return mustCreateJob(t, ctx, q, projectID)
	}
	first, second, quiet := newJob("first"), newJob("second"), newJob("quiet")
	fold := func(job *domain.Job, at time.Time, state domain.RunStateName, secs float64, count int) {
		require.NoError(t, q.FoldJobRunStats(ctx, system, lo.Times(count, func(int) store.JobRunSample { return runSample(job, at, state, secs) })))
	}
	for _, job := range []*domain.Job{first, second} {
		fold(job, now, domain.RunStateCompleted, 2, 15)
		fold(job, now, domain.RunStateFailed, 10, 5)
		fold(job, now, domain.RunStateCanceled, 900, 7)
		fold(job, now.Add(-26*time.Hour), domain.RunStateCompleted, 1, 6)
	}
	fold(quiet, now, domain.RunStateCompleted, 1, 19)
	_, err := q.AtomicRecordHealthResult(ctx, dispatch.EndpointKey(first.ProjectID, first.EnvironmentID, first.EndpointURL), 1, 0, 0, 1, 0.5, 0.5, 0.3, 0.2, 10)
	require.NoError(t, err)

	t.Run("INS-085 a window counts the runs of one busy job that gave an answer", func(t *testing.T) {
		windows, err := q.ListBusyJobWindows(ctx, system, since, 20, "", 10)
		require.NoError(t, err)
		require.Len(t, windows, 2, "a job with 19 runs is not busy, and canceled runs do not count")
		for _, w := range windows {
			assert.EqualValues(t, 20, w.Runs)
			assert.EqualValues(t, 5, w.Failed)
			assert.InDelta(t, 10, w.P95DurationSecs, 1e-9)
		}
	})

	t.Run("INS-085 the jobs come in pages", func(t *testing.T) {
		page, err := q.ListBusyJobWindows(ctx, system, since, 20, "", 1)
		require.NoError(t, err)
		require.Len(t, page, 1)
		rest, err := q.ListBusyJobWindows(ctx, system, since, 20, page[0].JobID, 1)
		require.NoError(t, err)
		require.Len(t, rest, 1)
		assert.ElementsMatch(t, []string{first.ID, second.ID}, []string{page[0].JobID, rest[0].JobID})
		end, err := q.ListBusyJobWindows(ctx, system, since, 20, rest[0].JobID, 1)
		require.NoError(t, err)
		assert.Empty(t, end)
	})

	t.Run("INS-050 Insights reads the score dispatch wrote, under the key dispatch builds", func(t *testing.T) {
		windows, err := q.ListBusyJobWindows(ctx, system, since, 20, "", 10)
		require.NoError(t, err)
		byJob := lo.KeyBy(windows, func(w store.JobRunWindow) string { return w.JobID })
		score, err := q.GetEndpointHealthScore(ctx, dispatch.EndpointKey(first.ProjectID, first.EnvironmentID, first.EndpointURL))
		require.NoError(t, err)
		require.NotNil(t, byJob[first.ID].EndpointHealth)
		assert.InDelta(t, score.HealthScore, *byJob[first.ID].EndpointHealth, 1e-9)
		assert.Nil(t, byJob[second.ID].EndpointHealth, "the second project calls the same URL and has no score")
	})

	t.Run("INS-085 the hours before are read by job", func(t *testing.T) {
		until := since.Truncate(time.Hour)
		hours, err := q.ListJobHours(ctx, system, []string{first.ID}, until.Add(-7*24*time.Hour), until)
		require.NoError(t, err)
		require.Len(t, hours, 1)
		assert.Equal(t, first.ID, hours[0].JobID)
		assert.EqualValues(t, 6, hours[0].Runs)
		assert.Zero(t, hours[0].Failed)
		assert.InDelta(t, 1, hours[0].P95DurationSecs, 1e-9)
	})

	t.Run("INS-085 the event of an anomaly is written for the project of the job only", func(t *testing.T) {
		anomaly := store.JobAnomaly{JobID: first.ID, Metric: "failure_rate", Value: 0.5, Average: 0.1, Limit: 0.2, Runs: 20}
		written, err := q.RecordJobAnomaly(ctx, mustProjectScope(t, second.ProjectID), anomaly)
		require.NoError(t, err)
		assert.False(t, written)
		written, err = q.RecordJobAnomaly(ctx, mustProjectScope(t, first.ProjectID), anomaly)
		require.NoError(t, err)
		assert.True(t, written)
		var project, aggregate string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT project_id::text, aggregate_id FROM event_outbox WHERE topic = $1`, store.TopicJobAnomaly).Scan(&project, &aggregate))
		assert.Equal(t, first.ProjectID, project)
		assert.Equal(t, first.ID, aggregate)
	})

	t.Run("INS-085 a deleted project is not looked at", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, second.ProjectID)
		require.NoError(t, err)
		windows, err := q.ListBusyJobWindows(ctx, system, since, 20, "", 10)
		require.NoError(t, err)
		require.Len(t, windows, 1)
		assert.Equal(t, first.ID, windows[0].JobID)
	})
}
