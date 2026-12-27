//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestCreateJobGroup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	group := &domain.JobGroup{
		ProjectID:   testutil.ID("project-create-job-group"),
		Name:        "Test Group",
		Slug:        "test-group",
		Description: "A test group",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))
	require.NotEmpty(t, group.ID)
	require.False(t, group.
		CreatedAt.
		IsZero())
}

func TestGetJobGroup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	group := &domain.JobGroup{
		ProjectID:   testutil.ID("project-get-job-group"),
		Name:        "Get Group",
		Slug:        "get-group",
		Description: "Group for get test",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))

	got, err := q.GetJobGroup(ctx, scopedProject(group.ProjectID), group.ID)
	require.NoError(t, err)
	require.Equal(t, "Get Group",

		got.
			Name)

	// Not found.
	_, err = q.GetJobGroup(ctx, scopedProject(group.ProjectID), newID())
	require.ErrorIs(t, err, store.
		ErrJobGroupNotFound)
}

func TestListJobGroups(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-list-job-groups")
	for i := range 3 {
		group := &domain.JobGroup{
			ProjectID: projectID,
			Name:      "Group " + string(rune('A'+i)),
			Slug:      "group-" + string(rune('a'+i)),
		}
		require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))
	}

	groups, err := q.ListJobGroups(ctx, scopedProject(projectID), 100, nil)
	require.NoError(t, err)
	require.Len(t, groups,
		3,
	)

	// Empty project.
	empty, err := q.ListJobGroups(ctx, scopedProject(testutil.ID("nonexistent")), 100, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestUpdateJobGroup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	group := &domain.JobGroup{
		ProjectID: testutil.ID("project-update-job-group"),
		Name:      "Original",
		Slug:      "original",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))

	group.Name = "Updated"
	group.Slug = "updated"
	group.Description = "Updated description"
	require.NoError(t, q.UpdateJobGroup(ctx, scopedProject(group.ProjectID), group))

	got, err := q.GetJobGroup(ctx, scopedProject(group.ProjectID), group.ID)
	require.NoError(t, err)
	require.Equal(t, "Updated",

		got.Name,
	)

	// Not found.
	notFound := &domain.JobGroup{ID: newID(), ProjectID: testutil.ID("x"), Name: "x", Slug: "x"}
	if err := q.UpdateJobGroup(ctx, scopedProject(notFound.ProjectID), notFound); !errors.Is(err, store.ErrJobGroupNotFound) {
		require.Failf(t, "test failure",

			"UpdateJobGroup(notfound) error = %v, want ErrJobGroupNotFound", err)
	}
}

func TestDeleteJobGroup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	group := &domain.JobGroup{
		ProjectID: testutil.ID("project-delete-job-group"),
		Name:      "Delete Me",
		Slug:      "delete-me",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))
	require.NoError(t, q.DeleteJobGroup(ctx, scopedProject(group.ProjectID), group.ID))

	_, err := q.GetJobGroup(ctx, scopedProject(group.ProjectID), group.ID)
	require.ErrorIs(t, err, store.
		ErrJobGroupNotFound)

	// Not found.
	if err := q.DeleteJobGroup(ctx, scopedProject(group.ProjectID), newID()); !errors.Is(err, store.ErrJobGroupNotFound) {
		require.Failf(t, "test failure",

			"DeleteJobGroup(notfound) error = %v, want ErrJobGroupNotFound", err)
	}
}

func TestListJobsByGroup_ReturnsOnlyGroupedJobs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-jobs-by-group")
	group := &domain.JobGroup{
		ProjectID: projectID,
		Name:      "Jobs Group",
		Slug:      "jobs-group",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))

	job := baseJob(newID(), projectID)
	job.GroupID = group.ID
	require.NoError(t, q.CreateJob(ctx,
		job))

	jobs, err := q.ListJobsByGroup(ctx, scopedProject(group.ProjectID), group.ID, 100, nil)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	// Empty group.
	empty, err := q.ListJobsByGroup(ctx, scopedProject(group.ProjectID), newID(), 100, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestPauseAndResumeJobsByGroup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-pause-resume-group")
	group := &domain.JobGroup{
		ProjectID: projectID,
		Name:      "Pause Group",
		Slug:      "pause-group",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))

	job := baseJob(newID(), projectID)
	job.GroupID = group.ID
	require.NoError(t, q.CreateJob(ctx,
		job))
	require.NoError(t, q.PauseJobsByGroup(ctx, scopedProject(group.ProjectID), group.ID))

	paused, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, paused.
		Paused,
	)
	require.NoError(t, q.ResumeJobsByGroup(ctx, scopedProject(group.ProjectID), group.ID))

	resumed, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.False(t, resumed.
		Paused)

	// Not found group.
	if err := q.PauseJobsByGroup(ctx, scopedProject(group.ProjectID), newID()); !errors.Is(err, store.ErrJobGroupNotFound) {
		require.Failf(t, "test failure",

			"PauseJobsByGroup(notfound) error = %v, want ErrJobGroupNotFound", err)
	}
	if err := q.ResumeJobsByGroup(ctx, scopedProject(group.ProjectID), newID()); !errors.Is(err, store.ErrJobGroupNotFound) {
		require.Failf(t, "test failure",

			"ResumeJobsByGroup(notfound) error = %v, want ErrJobGroupNotFound", err)
	}
}

func TestGetJobGroupStats(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-group-stats")
	group := &domain.JobGroup{
		ProjectID: projectID,
		Name:      "Stats Group",
		Slug:      "stats-group",
	}
	require.NoError(t, q.CreateJobGroup(ctx, scopedProject(group.ProjectID), group))

	job := baseJob(newID(), projectID)
	job.GroupID = group.ID
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := baseRun(job, newID())
	run.Status = domain.RunStateCompleted
	require.NoError(t, q.CreateRun(ctx,
		run))

	stats, err := q.GetJobGroupStats(ctx, scopedProject(group.ProjectID), group.ID)
	require.NoError(t, err)
	require.Equal(t, group.
		ID,
		stats.
			GroupID)
	require.Equal(t, 1, stats.
		RunCounts["completed"])

	// Not found.
	_, err = q.GetJobGroupStats(ctx, scopedProject(group.ProjectID), newID())
	require.ErrorIs(t, err, store.
		ErrJobGroupNotFound)
}

// A pause of a group must not take over a job that somebody paused on its own, and the resume must not start it.
func TestResumeJobsByGroup_KeepsAJobThatWasPausedOnItsOwn(t *testing.T) {
	for _, tc := range []struct {
		name       string
		groupFirst bool
	}{
		{"paused before the group", false},
		{"paused again after the group", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			q := mustStore(t)
			mustClean(t, ctx)
			projectID := testutil.ID("project-own-pause")
			scope := scopedProject(projectID)
			group := &domain.JobGroup{ProjectID: projectID, Name: "Own pause", Slug: "own-pause"}
			require.NoError(t, q.CreateJobGroup(ctx, scope, group))
			own, other := baseJob(newID(), projectID), baseJob(newID(), projectID)
			for _, job := range []*domain.Job{own, other} {
				job.GroupID = group.ID
				require.NoError(t, q.CreateJob(ctx, job))
			}

			pauseOwn := func() { require.NoError(t, q.PauseJob(ctx, scope, own.ID, "the endpoint is broken")) }
			if !tc.groupFirst {
				pauseOwn()
			}
			require.NoError(t, q.PauseJobsByGroup(ctx, scope, group.ID))
			if tc.groupFirst {
				pauseOwn()
			}
			require.NoError(t, q.ResumeJobsByGroup(ctx, scope, group.ID))

			kept, err := q.GetJob(ctx, own.ID)
			require.NoError(t, err)
			assert.True(t, kept.Paused)
			assert.Equal(t, "the endpoint is broken", kept.PauseReason)
			resumed, err := q.GetJob(ctx, other.ID)
			require.NoError(t, err)
			assert.False(t, resumed.Paused)
		})
	}
}
