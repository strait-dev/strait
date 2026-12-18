//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestJobWithSecretsKeepsItsEndpoint_ACC108 holds a job that has a secret to its endpoint and its
// environment for a key that may write jobs and not secrets, because a call carries the job's secrets.
func TestJobWithSecretsKeepsItsEndpoint_ACC108(t *testing.T) {
	const other = "https://other.example.com/run"
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "secret-endpoint-move")
	project, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	environment := func(name string) string {
		env := &domain.Environment{Name: name, Slug: name}
		require.NoError(t, api.admin.CreateEnvironment(ctx, project, env))
		return env.ID
	}
	production, staging := environment("prod-108"), environment("staging-108")

	rec := api.internal(http.MethodPost, "/v1/api-keys", projectID,
		`{"project_id":"`+projectID+`","name":"jobs only","expires_in_days":1,"scopes":["jobs:read","jobs:write"]}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var key CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &key))

	rec = api.bearer(http.MethodPost, "/v1/jobs", key.Key, `{"project_id":"`+projectID+
		`","name":"charge","slug":"charge","environment_id":"`+production+`","endpoint_url":"https://example.com/run"}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var job domain.Job
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &job))

	_, err = api.db.Pool.Exec(ctx, `INSERT INTO secrets
		(project_id, environment_id, scope_kind, scope_id, name, value_sealed, key_version)
		VALUES ($1, $2, 'job', $3, 'STRIPE_KEY', '\x01', 'v1')`, projectID, production, job.ID)
	require.NoError(t, err)

	patch := func(body string) int {
		return api.bearer(http.MethodPatch, "/v1/jobs/"+job.ID, key.Key, body).Code
	}
	require.Equal(t, http.StatusForbidden, patch(`{"endpoint_url":"`+other+`"}`), "the direct change is refused")

	assert.Equal(t, http.StatusForbidden, patch(`{"environment_id":"`+staging+`"}`), "the job stays in its environment")
	assert.Equal(t, http.StatusForbidden, patch(`{"endpoint_url":"`+other+`"}`))

	exposed := api.count(t, `SELECT count(*) FROM jobs j JOIN secrets s ON s.job_id = j.id AND s.environment_id = j.environment_id
		WHERE j.id = $1 AND j.endpoint_url = $2`, job.ID, other)
	assert.Zero(t, exposed, "the job's secret goes to an endpoint set without secrets:write")
}

// TestEveryMoveOfAJobsSecretsNeedsSecretsWrite_ACC260 sends each request that can make the calls of a
// job go to another address. While the job has a secret it needs secrets:write, and a refused request
// changes nothing. A job without a secret does not need it.
func TestEveryMoveOfAJobsSecretsNeedsSecretsWrite_ACC260(t *testing.T) {
	const (
		first  = "https://example.com/first"
		second = "https://example.com/second"
	)
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := newAppProject(t, api, "secret-moves")
	project, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	environment := func(name string) string {
		env := &domain.Environment{Name: name, Slug: name}
		require.NoError(t, api.admin.CreateEnvironment(ctx, project, env))
		return env.ID
	}
	production, staging := environment("prod-260"), environment("staging-260")

	newKey := func(scopes string) string {
		rec := api.internal(http.MethodPost, "/v1/api-keys", projectID,
			`{"project_id":"`+projectID+`","name":"k","expires_in_days":1,"scopes":[`+scopes+`]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var key CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &key))
		return key.Key
	}
	const jobScopes = `"jobs:read","jobs:write","jobs:trigger","runs:read","runs:write","dlq:read","dlq:replay"`
	jobsOnly, withSecrets := newKey(jobScopes), newKey(jobScopes+`,"secrets:write"`)

	// moved is a job whose version 1 called another endpoint than its version 2 does, with a dead
	// letter of version 1.
	type moved struct{ jobID, runID string }
	jobs := 0
	newMoved := func(t *testing.T, worker bool) moved {
		t.Helper()
		jobs++
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{
			ProjectID: &projectID, Slug: new("moved-" + strconv.Itoa(jobs)), EndpointURL: new(first),
		})
		dead := domain.RunStateDeadLetter
		run := testutil.MustCreateRun(t, ctx, api.admin, job, &testutil.RunOpts{Status: &dead})
		body := `{"endpoint_url":"` + second + `","environment_id":"` + production + `"}`
		if worker {
			body = `{"execution_mode":"worker","environment_id":"` + production + `"}`
		}
		rec := api.internal(http.MethodPatch, "/v1/jobs/"+job.ID, projectID, body)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return moved{jobID: job.ID, runID: run.ID}
	}
	canary := func(t *testing.T, m moved, traffic int) {
		t.Helper()
		_, err := api.db.Pool.Exec(ctx, `INSERT INTO canary_deployments
			(job_id, project_id, environment_id, source_version, target_version, traffic_pct, status)
			VALUES ($1, $2, $3, 1, 2, $4, 'active')`, m.jobID, projectID, production, traffic)
		require.NoError(t, err)
	}
	state := func(t *testing.T, m moved) string {
		t.Helper()
		var state string
		require.NoError(t, api.db.Pool.QueryRow(ctx, `SELECT j::text
			|| (SELECT count(*) FROM runs r WHERE r.definition_id = j.id)
			|| COALESCE((SELECT string_agg(c::text, ',') FROM canary_deployments c WHERE c.job_id = j.id), '')
			FROM jobs j WHERE j.id = $1`, m.jobID).Scan(&state))
		return state
	}

	patchJob := func(body string) func(moved) (string, string, string) {
		return func(m moved) (string, string, string) { return http.MethodPatch, "/v1/jobs/" + m.jobID, body }
	}
	onJob := func(method, path, body string) func(moved) (string, string, string) {
		return func(m moved) (string, string, string) { return method, "/v1/jobs/" + m.jobID + path, body }
	}
	onRun := func(path string) func(moved) (string, string, string) {
		return func(m moved) (string, string, string) { return http.MethodPost, "/v1/runs/" + m.runID + path, "" }
	}
	for _, tt := range []struct {
		name    string
		worker  bool
		traffic int
		// bulk requests answer 200 and say why each run was refused.
		bulk bool
		// reads answers without a write.
		reads bool
		call  func(moved) (method, path, body string)
	}{
		{name: "edit of the environment", call: patchJob(`{"environment_id":"` + staging + `"}`)},
		{name: "edit of the endpoint", call: patchJob(`{"endpoint_url":"` + first + `"}`)},
		{name: "edit of the fallback endpoint", call: patchJob(`{"fallback_endpoint_url":"` + first + `"}`)},
		{name: "edit from worker to http mode", worker: true, call: patchJob(`{"execution_mode":"http"}`)},
		{name: "endpoint route", call: onJob(http.MethodPost, "/endpoint", `{"endpoint_url":"`+first+`"}`)},
		{name: "endpoint route with a fallback", call: onJob(http.MethodPost, "/endpoint", `{"endpoint_url":"`+second+`","fallback_endpoint_url":"`+first+`"}`)},
		{name: "trigger of an older version", call: onJob(http.MethodPost, "/trigger", `{"version":1,"payload":{}}`)},
		{name: "dry run of an older version", reads: true, call: onJob(http.MethodPost, "/trigger", `{"version":1,"payload":{},"dry_run":true}`)},
		{name: "canary to an older version", call: onJob(http.MethodPost, "/canary", `{"source_version":1,"target_version":2,"traffic_pct":100}`)},
		{name: "canary traffic back to an older version", traffic: 100, call: onJob(http.MethodPatch, "/canary", `{"traffic_pct":50}`)},
		{name: "canary rollback to an older version", traffic: 100, call: onJob(http.MethodPost, "/canary/rollback", "")},
		{name: "replay of a run of an older version", call: onRun("/replay")},
		{name: "replay of a dead letter of an older version", call: onRun("/dlq-replay")},
		{name: "admin replay of a dead letter of an older version", call: func(m moved) (string, string, string) {
			return http.MethodPost, "/v1/admin/dlq/" + m.runID + "/replay", ""
		}},
		{name: "bulk replay", bulk: true, call: func(m moved) (string, string, string) {
			return http.MethodPost, "/v1/runs/bulk-replay", `{"run_ids":["` + m.runID + `"]}`
		}},
		{name: "bulk replay of dead letters", call: func(m moved) (string, string, string) {
			return http.MethodPost, "/v1/runs/bulk-dlq-replay", `{"run_ids":["` + m.runID + `"]}`
		}},
	} {
		for _, caller := range []struct {
			name, key       string
			secret, refused bool
		}{
			{name: "job with a secret, no secrets:write", key: jobsOnly, secret: true, refused: true},
			{name: "job with a secret, secrets:write", key: withSecrets, secret: true},
			{name: "job without a secret, no secrets:write", key: jobsOnly},
		} {
			t.Run("ACC-260 "+tt.name+": "+caller.name, func(t *testing.T) {
				m := newMoved(t, tt.worker)
				if tt.traffic > 0 {
					canary(t, m, tt.traffic)
				}
				if caller.secret {
					_, err := api.db.Pool.Exec(ctx, `INSERT INTO secrets
						(project_id, environment_id, scope_kind, scope_id, name, value_sealed, key_version)
						VALUES ($1, $2, 'job', $3, 'TOKEN', '\x01', 'v1')`, projectID, production, m.jobID)
					require.NoError(t, err)
				}
				before := state(t, m)

				method, path, body := tt.call(m)
				rec := api.bearer(method, path, caller.key, body)

				if caller.refused {
					if tt.bulk {
						assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
					} else {
						assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
						assert.Contains(t, rec.Body.String(), "secrets:write")
					}
					assert.Equal(t, before, state(t, m), "a refused request changes nothing")
					return
				}
				assert.Less(t, rec.Code, http.StatusMultipleChoices, rec.Body.String())
				if !tt.reads {
					assert.NotEqual(t, before, state(t, m), "the request took effect: %s", rec.Body.String())
				}
			})
		}
	}

	t.Run("ACC-260 a rollback of a canary that splits runs needs no secrets:write", func(t *testing.T) {
		m := newMoved(t, false)
		canary(t, m, 50)
		_, err := api.db.Pool.Exec(ctx, `INSERT INTO secrets
			(project_id, environment_id, scope_kind, scope_id, name, value_sealed, key_version)
			VALUES ($1, $2, 'job', $3, 'TOKEN', '\x01', 'v1')`, projectID, production, m.jobID)
		require.NoError(t, err)
		rec := api.bearer(http.MethodPost, "/v1/jobs/"+m.jobID+"/canary/rollback", jobsOnly, "")
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})

	t.Run("ACC-260 a replay on the current version needs no secrets:write", func(t *testing.T) {
		m := newMoved(t, false)
		_, err := api.db.Pool.Exec(ctx, `INSERT INTO secrets
			(project_id, environment_id, scope_kind, scope_id, name, value_sealed, key_version)
			VALUES ($1, $2, 'job', $3, 'TOKEN', '\x01', 'v1')`, projectID, production, m.jobID)
		require.NoError(t, err)
		rec := api.bearer(http.MethodPost, "/v1/runs/"+m.runID+"/replay?version=2", jobsOnly, "")
		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	})
}
