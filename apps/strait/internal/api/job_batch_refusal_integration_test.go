//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestBatchCreateKeepsTheItemsTheDatabaseAccepts pins that one refused item is
// an item error, not the end of the batch, and that no item error carries what
// the database said.
func TestBatchCreateKeepsTheItemsTheDatabaseAccepts(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	projectID := testutil.ID("batch-refusal")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-batch-refusal", Name: "batch"}))
	const absent = "0190c7b2-0000-7000-8000-00000000dead"

	job := func(slug, extra string) string {
		return `{"project_id":"` + projectID + `","name":"` + slug + `","slug":"` + slug + `","endpoint_url":"https://example.com/hook"` + extra + `}`
	}
	rec := api.internal(http.MethodPost, "/v1/jobs", projectID, job("taken", ""))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	send := func(t *testing.T, items ...string) (int, BatchCreateJobsResponse) {
		t.Helper()
		rec := api.internal(http.MethodPost, "/v1/jobs/batch", projectID, `{"jobs":[`+strings.Join(items, ",")+`]}`)
		var resp BatchCreateJobsResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
		for _, itemErr := range resp.Errors {
			for _, leak := range []string{"SQLSTATE", "constraint", "ERROR:", "_fkey", "_key", "invalid input syntax"} {
				assert.NotContains(t, itemErr.Message, leak)
			}
		}
		return rec.Code, resp
	}
	slugs := func(resp BatchCreateJobsResponse) []string {
		out := []string{}
		for _, created := range resp.Created {
			out = append(out, created.Slug)
		}
		return out
	}
	stored := func(slug string) int {
		return api.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = $2`, projectID, slug)
	}
	indexes := func(resp BatchCreateJobsResponse) []int {
		out := []int{}
		for _, itemErr := range resp.Errors {
			out = append(out, itemErr.Index)
		}
		return out
	}

	t.Run("REST-226 a taken slug between two new ones", func(t *testing.T) {
		status, resp := send(t, job("b1", ""), job("taken", ""), job("b2", ""))

		require.Equal(t, http.StatusCreated, status, resp)
		assert.Equal(t, []string{"b1", "b2"}, slugs(resp))
		assert.Equal(t, []int{1}, indexes(resp))
		assert.Contains(t, resp.Errors[0].Message, "already exists")
		assert.Equal(t, 1, stored("b1"))
		assert.Equal(t, 1, stored("b2"))
		assert.Equal(t, 1, stored("taken"))
	})

	t.Run("REST-226 a taken slug first", func(t *testing.T) {
		status, resp := send(t, job("taken", ""), job("b3", ""))

		require.Equal(t, http.StatusCreated, status, resp)
		assert.Equal(t, []string{"b3"}, slugs(resp))
		assert.Equal(t, []int{0}, indexes(resp))
		assert.Equal(t, 1, stored("b3"))
	})

	t.Run("REST-227 absent references and a malformed id", func(t *testing.T) {
		status, resp := send(t,
			job("no-env", `,"environment_id":"`+absent+`"`),
			job("no-group", `,"group_id":"`+absent+`"`),
			job("bad-id", `,"group_id":"zzz"`),
			job("b4", ""))

		require.Equal(t, http.StatusCreated, status, resp)
		assert.Equal(t, []string{"b4"}, slugs(resp))
		require.Equal(t, []int{0, 1, 2}, indexes(resp))
		assert.Equal(t, "a referenced resource does not exist", resp.Errors[0].Message)
		assert.Equal(t, "a referenced resource does not exist", resp.Errors[1].Message)
		assert.Equal(t, "invalid id: ids are UUIDs", resp.Errors[2].Message)
		assert.Equal(t, 1, stored("b4"))
	})

	t.Run("REST-227 a failure that is no refusal names the request only", func(t *testing.T) {
		_, err := api.db.Pool.Exec(ctx, `
			CREATE FUNCTION batch_break_job() RETURNS trigger LANGUAGE plpgsql
			AS 'BEGIN RAISE EXCEPTION ''secret internal detail''; END';
			CREATE TRIGGER batch_break_job BEFORE INSERT ON jobs FOR EACH ROW
			WHEN (NEW.slug = 'broken') EXECUTE FUNCTION batch_break_job()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS batch_break_job() CASCADE`)
			require.NoError(t, err)
		})

		status, resp := send(t, job("broken", ""), job("b5", ""))

		require.Equal(t, http.StatusCreated, status, resp)
		assert.Equal(t, []string{"b5"}, slugs(resp))
		require.Equal(t, []int{0}, indexes(resp))
		assert.Regexp(t, `^internal error \(request id .+\)$`, resp.Errors[0].Message)
		assert.NotContains(t, resp.Errors[0].Message, "secret internal detail")
	})

	t.Run("REST-226 a batch of refused items writes nothing", func(t *testing.T) {
		before := api.count(t, `SELECT count(*) FROM jobs`)

		status, resp := send(t, job("taken", ""), job("no-env-2", `,"environment_id":"`+absent+`"`))

		require.Equal(t, http.StatusBadRequest, status, resp)
		assert.Equal(t, []int{0, 1}, indexes(resp))
		assert.Equal(t, before, api.count(t, `SELECT count(*) FROM jobs`))
	})
}
