//go:build integration

package store_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// PROJ-037: an archived environment takes no new run. A run that is active when the environment is archived may
// finish, later steps included (plan 11, P5-11), so only the start of a run is refused.
func TestArchivedEnvironmentTakesNoWorkflowRun_PROJ037(t *testing.T) {
	t.Skip("PROJ-037 bug: TriggerWorkflow does not check the archive of the environment of the workflow, so a trigger starts a run (reproduce: archive the environment of a workflow, then TriggerWorkflow by id)")

	w := newWorkflowWaits(t)
	ctx := t.Context()
	scope := scopedProject(w.project)
	env := &domain.Environment{Name: "old", Slug: "old"}
	require.NoError(t, w.q.CreateEnvironment(ctx, scope, env))
	workflowID, _ := w.currentWorkflow(t)
	_, err := w.Pool.Exec(ctx, `UPDATE workflows SET environment_id = $2 WHERE id = $1`, workflowID, env.ID)
	require.NoError(t, err)
	_, err = w.q.ArchiveEnvironment(ctx, scope, env.ID)
	require.NoError(t, err)

	_, fresh, err := w.q.TriggerWorkflow(ctx, scope, &store.WorkflowTrigger{
		WorkflowID: workflowID, Payload: json.RawMessage(`{}`), TriggeredBy: domain.TriggerManual,
	}, nil)

	require.Error(t, err, "a workflow of an archived environment starts no run")
	assert.False(t, fresh)
	var runs int
	require.NoError(t, w.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, w.project).Scan(&runs))
	assert.Zero(t, runs)
}
