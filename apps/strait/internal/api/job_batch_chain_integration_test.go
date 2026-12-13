//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestBatchChainsAmongItsOwnJobs pins how a key of one environment chains the
// jobs of one batch: to a job the same batch creates, and to nothing else under
// that slug when the batch does not create it.
func TestBatchChainsAmongItsOwnJobs(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("batch-chain")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-batch-chain", Name: "chain"}))
	scope := testutil.AccessProjectScope(projectID)
	dev := &domain.Environment{ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "dev", Slug: "dev"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, dev))
	prod := &domain.Environment{ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "prod", Slug: "prod"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, prod))

	const rawKey = "strait_batch_chain_dev_key"
	require.NoError(t, api.admin.CreateAPIKey(ctx, &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, OrgID: "org-batch-chain", Name: "dev key",
		KeyHash: hashAPIKey(rawKey), KeyPrefix: "strait_batch", Scopes: []string{domain.ScopeJobsWrite},
		EnvironmentID: dev.ID,
	}))

	// item is a job of the dev environment. extra is more of its JSON.
	item := func(slug, extra string) string {
		return `{"project_id":"` + projectID + `","environment_id":"` + dev.ID + `","name":"` + slug + `","slug":"` + slug +
			`","endpoint_url":"https://example.com/hook"` + extra + `}`
	}
	onComplete := func(slug string) string { return `,"on_complete_trigger_job":"` + slug + `"` }
	onFailure := func(slug string) string { return `,"on_failure_trigger_job":"` + slug + `"` }
	send := func(t *testing.T, items ...string) (*httptest.ResponseRecorder, BatchCreateJobsResponse) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/jobs/batch",
			strings.NewReader(`{"jobs":[`+strings.Join(items, ",")+`]}`))
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		api.srv.ServeHTTP(rec, req)
		return rec, decodeBatch(t, rec)
	}
	inProd := func(t *testing.T, slug string) {
		t.Helper()
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
		_, err := api.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $1, slug = $2 WHERE id = $3`, prod.ID, slug, job.ID)
		require.NoError(t, err)
	}
	stored := func(t *testing.T, slug string) int {
		t.Helper()
		return api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = $2`, projectID, slug)
	}
	messages := func(resp BatchCreateJobsResponse) map[int]string {
		out := map[int]string{}
		for _, itemErr := range resp.Errors {
			out[itemErr.Index] = itemErr.Message
		}
		return out
	}

	t.Run("REST-298 a job chains to another job of the same batch, in either order", func(t *testing.T) {
		rec, resp := send(t,
			item("first-a", onComplete("later-z")), item("later-z", ""),
			item("later-b", onFailure("first-0")), item("first-0", ""),
			item("ring-x", onComplete("ring-y")), item("ring-y", onComplete("ring-x")))

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Empty(t, resp.Errors, rec.Body.String())
		assert.Len(t, resp.Created, 6)
	})

	t.Run("REST-299 a source fails when its target of the batch conflicts with a job of another environment", func(t *testing.T) {
		inProd(t, "taken-prod")

		// The sources sort before the target, between and after it, and one
		// reaches it only through another.
		rec, resp := send(t,
			item("a-source", onComplete("taken-prod")),
			item("taken-prod", ""),
			item("z-source", onFailure("taken-prod")),
			item("0-through", onComplete("a-source")),
			item("bystander", ""))

		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		require.Len(t, resp.Created, 1, rec.Body.String())
		assert.Equal(t, "bystander", resp.Created[0].Slug)
		failed := messages(resp)
		require.Len(t, failed, 4, rec.Body.String())
		assert.Contains(t, failed[1], "already exists")
		for index, target := range map[int]string{0: "taken-prod", 2: "taken-prod", 3: "a-source"} {
			assert.Equal(t, `chaining target not found: job "`+target+`" of this batch was not created`, failed[index])
		}
		for _, slug := range []string{"a-source", "z-source", "0-through"} {
			assert.Zero(t, stored(t, slug), slug)
		}
		assert.Equal(t, 1, stored(t, "bystander"))
		assert.Zero(t, api.count(t, `SELECT count(*) FROM job_versions v WHERE NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id = v.job_id)`))
	})

	t.Run("REST-299 a source fails when its target of the batch is refused before it is stored", func(t *testing.T) {
		rec, resp := send(t,
			item("source-of-bad", onComplete("bad-target")),
			item("bad-target", `,"timeout_secs":999999`))

		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, `chaining target not found: job "bad-target" of this batch was not created`, messages(resp)[0])
		assert.Zero(t, stored(t, "source-of-bad"))
	})

	t.Run("REST-300 a source whose target the server failed is told to retry", func(t *testing.T) {
		_, err := api.db.Pool.Exec(ctx, `
			CREATE FUNCTION batch_chain_fail() RETURNS trigger LANGUAGE plpgsql
			AS 'BEGIN RAISE EXCEPTION ''no'' USING ERRCODE = ''XX000''; END';
			CREATE TRIGGER batch_chain_fail BEFORE INSERT ON jobs FOR EACH ROW
			WHEN (NEW.slug = 'broken-target') EXECUTE FUNCTION batch_chain_fail()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS batch_chain_fail() CASCADE`)
			require.NoError(t, err)
		})

		rec, resp := send(t, item("a-waits", onComplete("broken-target")), item("broken-target", ""))

		require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.Regexp(t, `^chaining target job "broken-target" of this batch was not created; retry the batch \(request id .+\)$`, messages(resp)[0])
		assert.Zero(t, stored(t, "a-waits"))
	})

	t.Run("REST-235 a batch still chains to no job of another environment", func(t *testing.T) {
		inProd(t, "outside")

		rec, resp := send(t, item("reaches-out", onComplete("outside")))

		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, "chaining target not found", messages(resp)[0])
		assert.Zero(t, stored(t, "reaches-out"))
	})
}
