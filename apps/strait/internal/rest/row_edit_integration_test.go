//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// besideChange makes change in a transaction that stays open until every edit waits for the changed row, so
// each edit has read the row as it was before the change. It returns the answers in order.
func (a appRoleAPI) besideChange(
	t *testing.T, change func(context.Context, *store.Queries) error, edits ...func() *httptest.ResponseRecorder,
) []*httptest.ResponseRecorder {
	t.Helper()
	ctx := context.Background()
	answers := make([]*httptest.ResponseRecorder, len(edits))
	wg := tasks.New(t)
	require.NoError(t, pgx.BeginFunc(ctx, a.db.Pool, func(tx pgx.Tx) error {
		if err := change(ctx, store.New(tx)); err != nil {
			return err
		}
		for i, edit := range edits {
			wg.Go(func() { answers[i] = edit() })
		}
		assert.Eventually(t, func() bool {
			return a.count(t, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock'`) == len(edits)
		}, 10*time.Second, 5*time.Millisecond, "the edits never reached the changed row")
		return nil
	}))
	wg.Wait()
	return answers
}

func (a appRoleAPI) patch(path, projectID, body string) func() *httptest.ResponseRecorder {
	return func() *httptest.ResponseRecorder { return a.internal(http.MethodPatch, path, projectID, body) }
}

func requireAllOK(t *testing.T, answers []*httptest.ResponseRecorder) {
	t.Helper()
	for _, answer := range answers {
		require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
	}
}

// Two changes of different settings of one row both stand, and the edit that read the row first sees no
// error.
func TestEditBesideAnotherChange_BothStand(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	projectID := testutil.ID("row-edit")
	const orgID = "org-row-edit"
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: orgID, Name: "edits"}))
	scope := testutil.AccessProjectScope(projectID)
	newJob := func(t *testing.T) *domain.Job {
		t.Helper()
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		require.True(t, job.Enabled)
		return job
	}
	readJob := func(t *testing.T, id string) *domain.Job {
		t.Helper()
		job, err := api.admin.GetJobScoped(ctx, scope, id)
		require.NoError(t, err)
		return job
	}

	t.Run("REST-504 a job edit beside a batch disable", func(t *testing.T) {
		job := newJob(t)
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			_, err := q.BatchUpdateJobsEnabled(ctx, scope, []string{job.ID}, false)
			return err
		}, api.patch("/v2/jobs/"+job.ID, projectID, `{"description":"edited"}`)))
		got := readJob(t, job.ID)
		assert.False(t, got.Enabled)
		assert.Equal(t, "edited", got.Description)
	})

	t.Run("REST-504 without a project header", func(t *testing.T) {
		job := newJob(t)
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			_, err := q.BatchUpdateJobsEnabled(ctx, scope, []string{job.ID}, false)
			return err
		}, api.patch("/v2/jobs/"+job.ID, "", `{"description":"edited"}`)))
		got := readJob(t, job.ID)
		assert.False(t, got.Enabled)
		assert.Equal(t, "edited", got.Description)
	})

	t.Run("REST-505 a job edit beside the removal of its schedule", func(t *testing.T) {
		job := newJob(t)
		job.Cron = "0 * * * *"
		require.NoError(t, api.admin.UpdateJob(ctx, scope, job))
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			stopped, err := q.DeactivateExcessCronJobs(ctx, orgID, 0)
			assert.Equal(t, []string{job.ID}, stopped)
			return err
		}, api.patch("/v2/jobs/"+job.ID, projectID, `{"description":"edited"}`)))
		got := readJob(t, job.ID)
		assert.Empty(t, got.Cron)
		assert.Equal(t, "edited", got.Description)
	})

	t.Run("REST-506 several edits of one job beside a change", func(t *testing.T) {
		job := newJob(t)
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			_, err := q.BatchUpdateJobsEnabled(ctx, scope, []string{job.ID}, false)
			return err
		},
			api.patch("/v2/jobs/"+job.ID, projectID, `{"description":"edited"}`),
			api.patch("/v2/jobs/"+job.ID, projectID, `{"name":"renamed"}`),
			api.patch("/v2/jobs/"+job.ID, projectID, `{"max_attempts":7}`)))
		got := readJob(t, job.ID)
		assert.False(t, got.Enabled)
		assert.Equal(t, "edited", got.Description)
		assert.Equal(t, "renamed", got.Name)
		assert.Equal(t, 7, got.MaxAttempts)
		assert.Equal(t, job.Version+3, got.Version)
	})

	t.Run("REST-509 an environment edit beside a rename", func(t *testing.T) {
		env := &domain.Environment{ProjectID: projectID, Name: "old", Slug: "old"}
		parent := &domain.Environment{ProjectID: projectID, Name: "parent", Slug: "parent"}
		require.NoError(t, api.admin.CreateEnvironment(ctx, scope, env))
		require.NoError(t, api.admin.CreateEnvironment(ctx, scope, parent))
		// One edit takes the lock of the environment tree before the row and one takes only the row, so a
		// second run in the other order would deadlock.
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			renamed := *env
			renamed.Name = "new"
			return q.UpdateEnvironment(ctx, scope, &renamed)
		},
			api.patch("/v2/environments/"+env.ID, projectID, `{"slug":"edited"}`),
			api.patch("/v2/environments/"+env.ID, projectID, `{"parent_id":"`+parent.ID+`"}`)))
		got, err := api.admin.GetEnvironment(ctx, scope, env.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"new", "edited", parent.ID}, []string{got.Name, got.Slug, got.ParentID})
	})

	t.Run("REST-510 a job group edit beside a rename", func(t *testing.T) {
		group := &domain.JobGroup{ProjectID: projectID, Name: "old", Slug: "old"}
		require.NoError(t, api.admin.CreateJobGroup(ctx, scope, group))
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			renamed := *group
			renamed.Name = "new"
			return q.UpdateJobGroup(ctx, scope, &renamed)
		}, api.patch("/v2/job-groups/"+group.ID, projectID, `{"description":"edited"}`)))
		got, err := api.admin.GetJobGroup(ctx, scope, group.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"new", "edited"}, []string{got.Name, got.Description})
	})

	t.Run("REST-511 a job edit beside the delete of its group", func(t *testing.T) {
		group := &domain.JobGroup{ProjectID: projectID, Name: "gone", Slug: "gone"}
		require.NoError(t, api.admin.CreateJobGroup(ctx, scope, group))
		job := newJob(t)
		job.GroupID = group.ID
		require.NoError(t, api.admin.UpdateJob(ctx, scope, job))
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			return q.DeleteJobGroup(ctx, scope, group.ID)
		}, api.patch("/v2/jobs/"+job.ID, projectID, `{"description":"edited"}`)))
		got := readJob(t, job.ID)
		assert.Empty(t, got.GroupID)
		assert.Equal(t, "edited", got.Description)
	})

	t.Run("REST-512 a notification channel edit beside a disable", func(t *testing.T) {
		const key = "0123456789abcdef0123456789abcdef"
		sealing := store.New(api.db.Pool)
		sealing.SetSecretEncryptionKey(key)
		channel := &domain.NotificationChannel{
			ProjectID: projectID, Name: "old", ChannelType: "email", Enabled: true,
			Config: json.RawMessage(`{"recipients":["ops@example.com"]}`),
		}
		require.NoError(t, sealing.CreateNotificationChannel(ctx, channel))
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			q.SetSecretEncryptionKey(key)
			disabled := *channel
			disabled.Enabled = false
			return q.UpdateNotificationChannelScoped(ctx, scope, &disabled)
		}, api.patch("/v2/notification-channels/"+channel.ID, projectID, `{"name":"new"}`)))
		assert.Equal(t, 1, api.count(t, `SELECT count(*) FROM notification_channels WHERE id = $1 AND name = 'new' AND NOT enabled`, channel.ID))
	})
}

func TestPipelineEditBesideAnotherChange(t *testing.T) {
	ctx := context.Background()
	api := newReplayAPI(t)
	projectID, pipelineID := api.toolsPipeline(t, "row-edit-pipeline")
	scope := testutil.AccessProjectScope(projectID)
	jobID := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID}).ID
	read := func(t *testing.T) *domain.Pipeline {
		t.Helper()
		pipeline, err := api.admin.GetPipelineScoped(ctx, scope, pipelineID)
		require.NoError(t, err)
		return pipeline
	}
	stepRefs := func(t *testing.T) []string {
		t.Helper()
		steps, err := api.admin.ListStepsByPipelineScoped(ctx, scope, pipelineID)
		require.NoError(t, err)
		refs := make([]string, 0, len(steps))
		for i := range steps {
			refs = append(refs, steps[i].StepRef)
		}
		return refs
	}
	rename := func(name string) func(context.Context, *store.Queries) error {
		return func(ctx context.Context, q *store.Queries) error {
			pipeline, err := q.GetPipelineScoped(ctx, scope, pipelineID)
			if err != nil {
				return err
			}
			pipeline.Name = name
			return q.UpdatePipeline(ctx, pipeline)
		}
	}
	const path = "/v2/pipelines/"
	steps := `[{"step_ref":"charge","job_id":"` + jobID + `"},{"step_ref":"ship","job_id":"` + jobID + `"},{"step_ref":"notify","job_id":"` + jobID + `"}]`

	t.Run("REST-507 an edit adds a step beside a rename", func(t *testing.T) {
		before := read(t)
		answers := api.besideChange(t, rename("renamed"), api.patch(path+pipelineID, projectID, `{"steps":`+steps+`}`))
		requireAllOK(t, answers)
		var answer domain.Pipeline
		require.NoError(t, json.Unmarshal(answers[0].Body.Bytes(), &answer))
		got := read(t)
		assert.Equal(t, "renamed", answer.Name)
		assert.Equal(t, "renamed", got.Name)
		assert.Equal(t, before.Version+2, got.Version)
		assert.ElementsMatch(t, []string{"charge", "ship", "notify"}, stepRefs(t))
	})

	t.Run("REST-507 a rename beside an edit of other settings", func(t *testing.T) {
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			pipeline, err := q.GetPipelineScoped(ctx, scope, pipelineID)
			if err != nil {
				return err
			}
			pipeline.Enabled = false
			return q.UpdatePipeline(ctx, pipeline)
		}, api.patch(path+pipelineID, projectID, `{"name":"again"}`)))
		got := read(t)
		assert.Equal(t, "again", got.Name)
		assert.False(t, got.Enabled)
		assert.Len(t, stepRefs(t), 3)
	})

	saveDraft := func(t *testing.T, definition string) {
		t.Helper()
		rec := api.internal(http.MethodPut, path+pipelineID+"/draft", projectID, `{"definition":`+definition+`}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	publish := func() *httptest.ResponseRecorder {
		return api.internal(http.MethodPost, path+pipelineID+"/draft/publish", projectID, "")
	}

	t.Run("REST-508 a draft publish beside the removal of the schedule", func(t *testing.T) {
		pipeline := read(t)
		pipeline.Cron = "0 * * * *"
		require.NoError(t, api.admin.UpdatePipeline(ctx, pipeline))
		saveDraft(t, `{"description":"published"}`)
		requireAllOK(t, api.besideChange(t, func(ctx context.Context, q *store.Queries) error {
			stopped, err := q.DeactivateExcessCronJobs(ctx, "org-row-edit-pipeline", 0)
			assert.Equal(t, []string{pipelineID}, stopped)
			return err
		}, publish))
		got := read(t)
		assert.Empty(t, got.Cron)
		assert.Equal(t, "published", got.Description)
	})

	t.Run("REST-508 a draft publish beside a newer version is still a conflict", func(t *testing.T) {
		saveDraft(t, `{"description":"from an old version"}`)
		answer := api.besideChange(t, rename("newer"), publish)[0]
		assert.Equal(t, http.StatusConflict, answer.Code, answer.Body.String())
		got := read(t)
		assert.Equal(t, "newer", got.Name)
		assert.Equal(t, "published", got.Description)
	})
}
