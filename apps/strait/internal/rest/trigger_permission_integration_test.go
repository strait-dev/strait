//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// An event trigger starts its target later, when nobody checks who may. So the one who makes it has to hold the
// permission to start the target, or a key that may not start a job could do it by a detour.
func TestREST571_WhatStartsSomethingElseAsksForBothPermissions(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	as := signIn(t, api)
	p := newRoleProject(t, api, "trigger-permission", "owners")
	scope := testutil.AccessProjectScope(p.id)
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &p.id})
	other := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &p.id})
	pipeline := testutil.MustCreatePipeline(t, ctx, api.admin, &testutil.PipelineOpts{ProjectID: &p.id})
	source := &domain.EventSource{ProjectID: p.id, Name: "orders", Enabled: true}
	require.NoError(t, api.admin.CreateEventSource(ctx, source))

	key := func(scopes string) string {
		rec := api.internal(http.MethodPost, "/v2/api-keys", p.id, `{"name":"key","expires_in_days":1,"scopes":[`+scopes+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return created.Key
	}
	body := func(kind, id string) string {
		return `{"event_source_id":"` + source.ID + `","target":{"kind":"` + kind + `","id":"` + id + `"}}`
	}
	stored := func() int {
		triggers, err := api.admin.ListEventSubscriptionsBySource(ctx, scope, source.ID)
		require.NoError(t, err)
		return len(triggers)
	}
	const path = "/v2/event-triggers"

	// A person whose role may not start jobs, and who was given one job by a policy.
	starter := &domain.ProjectRole{ProjectID: p.id, Name: "wiring", Permissions: []string{domain.PermissionEventsWrite}}
	require.NoError(t, api.admin.CreateProjectRole(ctx, starter))
	require.NoError(t, api.admin.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: p.id, UserID: "reader", RoleID: starter.ID}))
	require.NoError(t, api.admin.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
		ProjectID: p.id, ResourceType: "job", ResourceID: job.ID, UserID: "reader", Actions: []string{domain.PermissionJobsTrigger},
	}))

	refused := []struct {
		name string
		code int
	}{
		{"events:write alone, a job", p.bearer(http.MethodPost, path, key(`"events:write"`), body("job", job.ID)).Code},
		{"events:write alone, a pipeline", p.bearer(http.MethodPost, path, key(`"events:write"`), body("pipeline", pipeline.ID)).Code},
		{"the trigger of another kind", p.bearer(http.MethodPost, path, key(`"events:write","jobs:trigger"`), body("pipeline", pipeline.ID)).Code},
		{"the trigger alone", p.bearer(http.MethodPost, path, key(`"jobs:trigger"`), body("job", job.ID)).Code},
		{"a person without it", as(p, "reader", http.MethodPost, path, body("job", other.ID)).Code},
	}
	for _, r := range refused {
		assert.Equal(t, http.StatusForbidden, r.code, r.name)
	}
	assert.Zero(t, stored(), "a refused caller saves nothing")

	made := p.bearer(http.MethodPost, path, key(`"events:write","jobs:trigger"`), body("job", job.ID))
	assert.Equal(t, http.StatusCreated, made.Code, made.Body.String())
	made = p.bearer(http.MethodPost, path, key(`"events:write","pipelines:trigger"`), body("pipeline", pipeline.ID))
	assert.Equal(t, http.StatusCreated, made.Code, made.Body.String())
	made = as(p, "reader", http.MethodPost, path, body("job", job.ID))
	assert.NotEqual(t, http.StatusForbidden, made.Code, "a policy on the job gives its permission: %s", made.Body.String())
}
