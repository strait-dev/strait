//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

func TestCreateJobWritesItsFirstVersion(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-create"))

	scope := scopedProject(job.ProjectID)
	got, err := q.GetJobVersionByVersionID(ctx, scope, job.ID, job.VersionID)
	require.NoError(t, err)
	require.Equal(t, job.VersionID, got.VersionID)
	require.Equal(t, job.EndpointURL, got.EndpointURL)
	require.Equal(t, job.MaxAttempts, got.MaxAttempts)

	_, err = q.GetJobVersionByVersionID(ctx, scope, job.ID, newID())
	require.ErrorIs(t, err, store.ErrJobVersionNotFound)
}

func TestEveryJobEditMakesAVersion(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-list"))
	job.Name = "second"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	require.NoError(t, q.UpdateJobEndpoint(ctx, scopedProject(job.ProjectID), job.ID, "https://example.com/moved", "", "secret"))

	versions, err := q.ListJobVersionsByJob(ctx, scopedProject(job.ProjectID), job.ID, 10, nil)
	require.NoError(t, err)
	require.Len(t, versions, 3)
	require.Equal(t, []int{3, 2, 1}, []int{versions[0].Version, versions[1].Version, versions[2].Version})
	require.Equal(t, "https://example.com/moved", versions[0].EndpointURL)
	require.NotEqual(t, versions[0].VersionID, versions[1].VersionID)

	before, err := q.GetJobAtVersion(ctx, job.ID, 2)
	require.NoError(t, err)
	require.Equal(t, "second", before.Name)
	require.NotEqual(t, "https://example.com/moved", before.EndpointURL)

	empty, err := q.ListJobVersionsByJob(ctx, scopedProject(job.ProjectID), newID(), 10, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestGetJobVersionByVersionID_Lookup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-by-vid"))

	got, err := q.GetJobVersionByVersionID(ctx, scopedProject(job.ProjectID), job.ID, job.VersionID)
	require.NoError(t, err)
	require.Equal(t, job.ID, got.JobID)

	for _, unknown := range []string{newID(), "nonexistent"} {
		_, err = q.GetJobVersionByVersionID(ctx, scopedProject(job.ProjectID), job.ID, unknown)
		require.ErrorIs(t, err, store.ErrJobVersionNotFound)
	}
}

func TestRunsArePinnedToAJobVersion(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	// edited is a job whose first version allows 2 attempts and whose second allows 7.
	edited := func(t *testing.T, project string) (*domain.Job, string) {
		t.Helper()
		mustClean(t, ctx)
		job := baseJob(newID(), testutil.ID(project))
		job.MaxAttempts = 2
		require.NoError(t, q.CreateJob(ctx, job))
		firstVersionID := job.VersionID
		job.MaxAttempts = 7
		require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
		return job, firstVersionID
	}

	t.Run("RUNS-013 a run that names no version pins the current one", func(t *testing.T) {
		job, _ := edited(t, "project-pin-current")
		run := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, run))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, 2, got.JobVersion)
		require.Equal(t, job.VersionID, got.JobVersionID)
		require.Equal(t, 7, got.MaxAttempts)
	})

	t.Run("RUNS-013 a run that names an older version takes its settings", func(t *testing.T) {
		job, firstVersionID := edited(t, "project-pin-older")
		run := baseRun(job, newID())
		run.JobVersion = 1
		require.NoError(t, q.CreateRun(ctx, run))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, 1, got.JobVersion)
		require.Equal(t, firstVersionID, got.JobVersionID)
		require.Equal(t, 2, got.MaxAttempts)
	})

	t.Run("RUNS-013 a run that names a missing version is refused", func(t *testing.T) {
		job, _ := edited(t, "project-pin-missing")
		run := baseRun(job, newID())
		run.JobVersion = 9
		require.ErrorIs(t, q.CreateRun(ctx, run), store.ErrJobVersionNotFound)
		_, err := q.GetRun(ctx, run.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})

	t.Run("RUNS-012 a job whose current version row is gone creates no run", func(t *testing.T) {
		job, _ := edited(t, "project-pin-gone")
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM job_versions WHERE job_id = $1 AND version = $2`, job.ID, job.Version)
		require.NoError(t, err)

		run := baseRun(job, newID())
		require.ErrorIs(t, q.CreateRun(ctx, run), store.ErrJobVersionNotFound)
		_, err = q.GetRun(ctx, run.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})
}

func TestGetJobAtVersion_SupersededAndMissing(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-at-version"))
	firstName := job.Name
	job.Name = "versioned-name"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	got, err := q.GetJobAtVersion(ctx, job.ID, 1)
	require.NoError(t, err)
	require.Equal(t, firstName, got.Name)
	got, err = q.GetJobAtVersion(ctx, job.ID, 2)
	require.NoError(t, err)
	require.Equal(t, "versioned-name", got.Name)

	_, err = q.GetJobAtVersion(ctx, job.ID, 999)
	require.ErrorIs(t, err, store.ErrJobVersionNotFound)
}

func TestGetJobAtVersion_PreservesExecutionSnapshot(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-execution-snapshot"))

	poisonPinned := 7
	job.Name = "pinned-execution-config"
	job.ExecutionMode = domain.ExecutionModeWorker
	job.Queue = "critical"
	job.PreferredRegions = []string{"iad1", "sfo1"}
	job.PoisonPillThreshold = &poisonPinned
	job.DebounceWindowSecs = 11
	job.BatchWindowSecs = 12
	job.BatchMaxSize = 13
	job.OnCompleteTriggerWorkflow = "workflow-pinned"
	job.OnCompleteTriggerJob = "job-pinned"
	job.OnCompletePayloadMapping = json.RawMessage(`{"complete":"pinned"}`)
	job.OnFailureTriggerJob = "job-failure-pinned"
	job.OnFailureTriggerWorkflow = "workflow-failure-pinned"
	job.OnFailurePayloadMapping = json.RawMessage(`{"failure":"pinned"}`)
	job.EndpointSigningSecret = "signing-secret-pinned"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	require.NoError(t, q.PauseJob(ctx, scopedProject(job.ProjectID), job.ID, "versioned pause"),
	)

	job, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)

	pinnedVersion := job.Version

	poisonLive := 3
	job.Name = "live-execution-config"
	job.ExecutionMode = domain.ExecutionModeHTTP
	job.Queue = "default"
	job.PreferredRegions = []string{"fra1"}
	job.PoisonPillThreshold = &poisonLive
	job.DebounceWindowSecs = 21
	job.BatchWindowSecs = 22
	job.BatchMaxSize = 23
	job.OnCompleteTriggerWorkflow = "workflow-live"
	job.OnCompleteTriggerJob = "job-live"
	job.OnCompletePayloadMapping = json.RawMessage(`{"complete":"live"}`)
	job.OnFailureTriggerJob = "job-failure-live"
	job.OnFailureTriggerWorkflow = "workflow-failure-live"
	job.OnFailurePayloadMapping = json.RawMessage(`{"failure":"live"}`)
	job.EndpointSigningSecret = "signing-secret-live"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	require.NoError(t, q.ResumeJob(ctx, scopedProject(job.ProjectID), job.ID))

	got, err := q.GetJobAtVersion(ctx, job.ID, pinnedVersion)
	require.NoError(t, err)
	require.Equal(t, "pinned-execution-config",

		got.Name)
	require.Equal(t, domain.
		ExecutionModeWorker,

		got.ExecutionMode,
	)
	require.Equal(t, "critical",

		got.
			Queue)
	require.True(t, reflect.
		DeepEqual(got.PreferredRegions,
			[]string{"iad1",
				"sfo1"}))
	require.False(t, got.PoisonPillThreshold ==
		nil || *got.PoisonPillThreshold !=
		poisonPinned,
	)
	require.False(t, got.DebounceWindowSecs !=
		11 ||
		got.BatchWindowSecs !=
			12 || got.
		BatchMaxSize !=
		13)
	require.False(t, got.OnCompleteTriggerWorkflow !=
		"workflow-pinned" ||
		got.OnCompleteTriggerJob !=
			"job-pinned")
	require.True(t, jsonEqual(got.OnCompletePayloadMapping,

		json.
			RawMessage(`{"complete":"pinned"}`)))
	require.False(t, got.OnFailureTriggerWorkflow !=
		"workflow-failure-pinned" ||
		got.
			OnFailureTriggerJob !=
			"job-failure-pinned",
	)
	require.True(t, jsonEqual(got.OnFailurePayloadMapping,

		json.RawMessage(
			`{"failure":"pinned"}`,
		),
	))
	require.False(t, !got.Paused ||
		got.
			PauseReason !=
			"versioned pause" ||
		got.PausedAt ==
			nil)
	require.Equal(t, "signing-secret-pinned",

		got.
			EndpointSigningSecret,
	)

}

func TestUpdateJob_StaleVersionDoesNotCreateSnapshot(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-stale-snapshot"))
	stale := *job

	job.Name = "winner"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	stale.Name = "stale"
	if err := q.UpdateJob(ctx, scopedProject(stale.ProjectID), &stale); !errors.Is(err, store.ErrJobVersionConflict) {
		require.Failf(t, "test failure",

			"UpdateJob(stale) error = %v, want ErrJobVersionConflict", err)
	}

	var poisoned int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM job_versions WHERE job_id = $1 AND name = $2`, job.ID, "stale").Scan(&poisoned))
	require.EqualValues(t, 0, poisoned)

	current, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)

	current.Name = "valid-after-stale"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(current.ProjectID), current))
	require.Equal(t, job.Version+
		1,
		current.Version,
	)

}

func TestUpdateJob_StaleVersionDoesNotBlockFutureSnapshot(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-job-version-stale-future"))
	stale := *job

	job.Name = "winner-before-stale"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	winnerVersion := job.Version

	stale.Name = "stale-poison"
	if err := q.UpdateJob(ctx, scopedProject(stale.ProjectID), &stale); !errors.Is(err, store.ErrJobVersionConflict) {
		require.Failf(t, "test failure",

			"UpdateJob(stale) error = %v, want ErrJobVersionConflict", err)
	}

	current, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)

	current.Name = "valid-after-stale"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(current.ProjectID), current))

	versioned, err := q.GetJobAtVersion(ctx, job.ID, winnerVersion)
	require.NoError(t, err)
	require.Equal(t, "winner-before-stale",

		versioned.
			Name)
	require.Equal(t, winnerVersion+
		1, current.
		Version)

}
