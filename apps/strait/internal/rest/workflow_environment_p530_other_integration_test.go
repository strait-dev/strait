//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// PROJ-037: the trigger route of a workflow in an archived environment answers as the trigger route of a job does,
// 409 "environment is archived", and starts no run. Unarchiving lets the next trigger through.
func TestArchivedEnvironmentRefusesAWorkflowTriggerOverHTTP_PROJ037(t *testing.T) {
	a := newBigInputAPIOn(t, false)
	ctx := t.Context()
	scope, err := store.NewProjectScope(a.project)
	require.NoError(t, err)
	env := &domain.Environment{Name: "old", Slug: "old"}
	require.NoError(t, a.admin.CreateEnvironment(ctx, scope, env))
	_, err = a.db.Pool.Exec(ctx, `UPDATE workflows SET environment_id = $2 WHERE id = $1`, a.workflow, env.ID)
	require.NoError(t, err)
	_, err = a.admin.ArchiveEnvironment(ctx, scope, env.ID)
	require.NoError(t, err)

	rec := a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":{}}`)

	assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "environment is archived")
	var runs int
	require.NoError(t, a.db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE project_id = $1`, a.project).Scan(&runs))
	assert.Zero(t, runs)

	_, err = a.admin.UnarchiveEnvironment(ctx, scope, env.ID)
	require.NoError(t, err)
	answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":{}}`), http.StatusCreated)
}
