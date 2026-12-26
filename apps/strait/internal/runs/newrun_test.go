package runs_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
)

func newRunTestJob() *domain.Job {
	return &domain.Job{
		ID: "job-1", ProjectID: "proj-1", Version: 3, VersionID: "version-3",
		ExecutionMode: domain.ExecutionModeWorker, Queue: "critical", TimeoutSecs: 30,
		Tags:               map[string]string{"team": "platform", "tier": "base"},
		DefaultRunMetadata: map[string]string{"source": "job", "region": "eu"},
	}
}

func TestRUNS340_NewRunTakesIdentityAndPinsFromTheJob(t *testing.T) {
	t.Parallel()

	run := runs.NewRun(newRunTestJob(), runs.Spec{Run: domain.JobRun{
		JobID: "other", ProjectID: "other", Attempt: 7, TriggeredBy: domain.TriggerSpawn,
	}})

	assert.NotEmpty(t, run.ID)
	assert.Equal(t, "job-1", run.JobID)
	assert.Equal(t, "proj-1", run.ProjectID)
	assert.Equal(t, 1, run.Attempt)
	assert.Equal(t, 3, run.JobVersion)
	assert.Equal(t, "version-3", run.JobVersionID)
	assert.Equal(t, domain.ExecutionModeWorker, run.ExecutionMode)
	assert.Equal(t, "critical", run.QueueName)
	assert.Equal(t, domain.RunStateQueued, run.Status)
	assert.Equal(t, domain.TriggerSpawn, run.TriggeredBy)
}

func TestRUNS341_NewRunGivesJobDefaultsOnlyWhenAskedFor(t *testing.T) {
	t.Parallel()

	own := domain.JobRun{
		Tags:     map[string]string{"tier": "gold"},
		Metadata: map[string]string{"source": "caller"},
	}

	t.Run("the job's tags and metadata go under the run's own", func(t *testing.T) {
		t.Parallel()
		job := newRunTestJob()
		run := runs.NewRun(job, runs.Spec{Run: own, JobDefaults: true})

		assert.Equal(t, map[string]string{"team": "platform", "tier": "gold"}, run.Tags)
		assert.Equal(t, map[string]string{"source": "caller", "region": "eu"}, run.Metadata)
		assert.NotNil(t, run.ExpiresAt)
		run.Tags["team"], run.Metadata["region"] = "changed", "changed"
		assert.Equal(t, "platform", job.Tags["team"], "the run owns its maps")
		assert.Equal(t, "eu", job.DefaultRunMetadata["region"])
		assert.Equal(t, map[string]string{"tier": "gold"}, own.Tags)
	})

	t.Run("without them the run carries only its own and no start deadline", func(t *testing.T) {
		t.Parallel()
		run := runs.NewRun(newRunTestJob(), runs.Spec{Run: own})

		assert.Equal(t, own.Tags, run.Tags)
		assert.Equal(t, own.Metadata, run.Metadata)
		assert.Nil(t, run.ExpiresAt)
	})

	t.Run("nothing on either side stays nil", func(t *testing.T) {
		t.Parallel()
		run := runs.NewRun(&domain.Job{ID: "job-1", ProjectID: "proj-1"}, runs.Spec{JobDefaults: true})

		assert.Nil(t, run.Tags)
		assert.Nil(t, run.Metadata)
	})
}

func TestNewRunMetadataOwnership(t *testing.T) {
	t.Parallel()

	t.Run("without ownership each run copies the metadata it is given", func(t *testing.T) {
		t.Parallel()
		job := newRunTestJob()
		shared := map[string]string{"source": "caller"}
		first := runs.NewRun(job, runs.Spec{Run: domain.JobRun{Metadata: shared}, JobDefaults: true})
		second := runs.NewRun(job, runs.Spec{Run: domain.JobRun{Metadata: shared}, JobDefaults: true})

		first.Metadata["region"] = "changed"
		assert.Equal(t, "eu", second.Metadata["region"], "runs never alias each other's metadata")
		assert.Equal(t, "eu", job.DefaultRunMetadata["region"], "a run never mutates the job's defaults")
		assert.Equal(t, "caller", shared["source"], "a run never mutates the caller's map")
	})

	t.Run("with ownership and no job defaults the run keeps the handed map", func(t *testing.T) {
		t.Parallel()
		job := &domain.Job{ID: "job-1", ProjectID: "proj-1"}
		owned := map[string]string{"source": "caller"}
		run := runs.NewRun(job, runs.Spec{
			Run:         domain.JobRun{Metadata: owned},
			JobDefaults: true,
			OwnMetadata: true,
		})

		run.Metadata["added"] = "yes"
		assert.Equal(t, map[string]string{"source": "caller", "added": "yes"}, owned)
	})

	t.Run("with ownership job defaults go under the run's entries in its map", func(t *testing.T) {
		t.Parallel()
		job := newRunTestJob()
		owned := map[string]string{"source": "caller", "extra": "run"}
		run := runs.NewRun(job, runs.Spec{
			Run:         domain.JobRun{Metadata: owned},
			JobDefaults: true,
			OwnMetadata: true,
		})

		assert.Equal(t, map[string]string{
			"source": "caller", "region": "eu", "extra": "run",
		}, run.Metadata)
		run.Metadata["region"] = "changed"
		assert.Equal(t, "eu", job.DefaultRunMetadata["region"], "the job's map stays independent")
	})

	t.Run("with ownership and no run metadata the job defaults are copied", func(t *testing.T) {
		t.Parallel()
		job := newRunTestJob()
		run := runs.NewRun(job, runs.Spec{JobDefaults: true, OwnMetadata: true})

		assert.Equal(t, job.DefaultRunMetadata, run.Metadata)
		run.Metadata["region"] = "changed"
		assert.Equal(t, "eu", job.DefaultRunMetadata["region"])
	})

	t.Run("with ownership nothing on either side stays nil", func(t *testing.T) {
		t.Parallel()
		run := runs.NewRun(
			&domain.Job{ID: "job-1", ProjectID: "proj-1"},
			runs.Spec{JobDefaults: true, OwnMetadata: true},
		)
		assert.Nil(t, run.Metadata)
	})
}

func TestRUNS342_NewRunStartDeadlineCountsFromWhenTheRunIsDue(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	later := now.Add(24 * time.Hour)
	for name, tt := range map[string]struct {
		ttl, defaultTTL time.Duration
		jobTTL          int
		scheduledAt     *time.Time
		due             time.Time
		want            time.Duration
		status          domain.RunStateName
	}{
		"the caller's ttl":        {ttl: time.Minute, jobTTL: 600, defaultTTL: time.Hour, due: now, want: time.Minute, status: domain.RunStateQueued},
		"then the job's":          {jobTTL: 600, defaultTTL: time.Hour, due: now, want: 10 * time.Minute, status: domain.RunStateQueued},
		"then the server's":       {defaultTTL: time.Hour, due: now, want: time.Hour, status: domain.RunStateQueued},
		"then the attempt's":      {due: now, want: 90 * time.Second, status: domain.RunStateQueued},
		"from the scheduled time": {scheduledAt: &later, due: later, want: 90 * time.Second, status: domain.RunStateScheduled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			job := newRunTestJob()
			job.RunTTLSecs = tt.jobTTL

			run := runs.NewRun(job, runs.Spec{
				Run:         domain.JobRun{ScheduledAt: tt.scheduledAt},
				JobDefaults: true,
				TTL:         tt.ttl,
				DefaultTTL:  tt.defaultTTL,
				Now:         now,
			})

			require.NotNil(t, run.ExpiresAt)
			assert.Equal(t, tt.due.Add(tt.want), *run.ExpiresAt)
			assert.Equal(t, tt.status, run.Status)
		})
	}
}
