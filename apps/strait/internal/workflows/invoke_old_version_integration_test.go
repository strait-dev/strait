//go:build integration

package workflows_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// ACC-263: a run carries the secrets its job has now, and a workflow has no right to write secrets. An invoke that
// names a version which calls another address than the job does now is refused for a job with secrets, as a trigger
// of that version is, also when the job got its secret after the invoke opened.
func TestInvoke_ACC263_AnOldVersionDoesNotTakeTheSecretsOfTheJobToItsOldAddress(t *testing.T) {
	s := newSelectDB(t, "workflows-acc-263")
	var jobID, projectID string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT id::text, project_id::text FROM jobs WHERE slug = $1`, s.jobSlug).
		Scan(&jobID, &projectID))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	ctx := store.ProjectScopedContext(t.Context(), projectID)
	move := func(url string) {
		job, err := s.q.GetJobScoped(ctx, scope, jobID)
		require.NoError(t, err)
		job.EndpointURL = url
		require.NoError(t, s.q.UpdateJob(ctx, scope, job))
	}
	addSecret := func() {
		_, err := s.pool.Exec(t.Context(), `INSERT INTO secrets (id, project_id, scope_kind, scope_id, name, value_sealed, key_version)
			VALUES ($1, $2, 'job', $3, 'TOKEN', '\x00', 'v1')`, uuid.NewString(), projectID, jobID)
		require.NoError(t, err)
	}
	old := store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, Version: "1"}
	move("https://new.example.com/webhook")

	waiting := s.runAt(t, 0, nil)
	saved := s.open(t, waiting, 0, invokeStepOf("child", old))
	require.Equal(t, store.StepStateWaiting, saved.State, "a job without secrets runs any of its versions")
	s.waitOn(t, waiting)

	addSecret()
	run := s.runAt(t, 0, nil)
	assert.Equal(t, store.ErrorTypeTargetNotFound, s.invokeRefused(t, run, old))
	current := s.runAt(t, 0, nil)
	saved = s.open(t, current, 0, invokeStepOf("child", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, Version: "2"}))
	assert.Equal(t, store.StepStateWaiting, saved.State, "the version that calls the address of now")

	s.fire(t) // would start the child of the waiting run
	var children int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE parent_run_id = $1`, waiting).Scan(&children))
	assert.Zero(t, children, "the secret came before the child started")
	assert.Equal(t, store.StepStateFailed, s.decisionOf(t, waiting, "child").State)

	move("https://example.com/webhook")
	back := s.runAt(t, 0, nil)
	saved = s.open(t, back, 0, invokeStepOf("child", old))
	assert.Equal(t, store.StepStateWaiting, saved.State, "the job calls the old address again")
}
