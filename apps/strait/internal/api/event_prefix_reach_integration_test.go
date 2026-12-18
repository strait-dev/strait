//go:build integration

package api

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TRIG-066: a send by prefix finds the open waits its caller reaches and no other: those of the environment of the key,
// of its project, and of the kind of run the key may trigger.
func TestTRIG066_ASendByPrefixReachesWhatItsKeyReaches(t *testing.T) {
	api := newAppRoleAPI(t)
	projectID, otherID := newAppProject(t, api, "prefix-reach"), newAppProject(t, api, "prefix-other")
	scope := testutil.AccessProjectScope(projectID)
	staging, production := &domain.Environment{Name: "staging", Slug: "staging"}, &domain.Environment{Name: "production", Slug: "production"}
	require.NoError(t, api.admin.CreateEnvironment(t.Context(), scope, staging))
	require.NoError(t, api.admin.CreateEnvironment(t.Context(), scope, production))

	wait := func(project, environmentID, key string) {
		t.Helper()
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &project})
		job.EnvironmentID = environmentID
		require.NoError(t, api.admin.CreateJob(t.Context(), job))
		waiting := domain.RunStateWaiting
		run := testutil.MustCreateRun(t, t.Context(), api.admin, job, &testutil.RunOpts{Status: &waiting})
		require.NoError(t, api.admin.CreateEventTrigger(t.Context(), &domain.EventTrigger{
			ID: uuid.Must(uuid.NewV7()).String(), EventKey: key, ProjectID: project, EnvironmentID: environmentID,
			SourceType: domain.EventSourceJobRun, JobRunID: run.ID, Status: domain.EventTriggerStatusWaiting,
			TimeoutSecs: 300, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(5 * time.Minute), TriggerType: domain.TriggerTypeEvent,
		}))
	}
	wait(projectID, staging.ID, "order:staging")
	wait(projectID, production.ID, "order:production")
	wait(projectID, "", "order:project")
	wait(projectID, staging.ID, "invoice:staging")
	wait(otherID, "", "order:other")

	send := func(name, environmentID string, scopes ...string) []string {
		t.Helper()
		_, err := api.db.Pool.Exec(t.Context(), `DELETE FROM events`)
		require.NoError(t, err)
		expires := time.Now().Add(time.Hour)
		raw := "strait_000000000000000000000000" + name
		require.NoError(t, api.admin.CreateAPIKey(t.Context(), &domain.APIKey{
			ProjectID: projectID, EnvironmentID: environmentID, Name: name, KeyHash: hashAPIKey(raw),
			KeyPrefix: raw[:domain.APIKeyPrefixLen], Scopes: scopes, ExpiresAt: &expires,
		}))
		rec := api.bearer(http.MethodPost, "/v1/events/prefix/order:/send", raw, `{"payload":{}}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		rows, err := api.db.Pool.Query(t.Context(), `SELECT event_key FROM events ORDER BY event_key`)
		require.NoError(t, err)
		keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return keys
	}

	assert.Equal(t, []string{"order:staging"}, send("staging", staging.ID, domain.ScopeJobsTrigger))
	assert.Equal(t, []string{"order:production"}, send("production", production.ID, domain.ScopeJobsTrigger))
	assert.Equal(t, []string{"order:production", "order:project", "order:staging"}, send("project", "", domain.ScopeJobsTrigger))
	assert.Empty(t, send("pipelines", "", domain.ScopePipelinesTrigger), "the waits are of job runs")
}
