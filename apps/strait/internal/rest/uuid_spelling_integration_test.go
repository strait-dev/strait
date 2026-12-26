//go:build integration

package rest

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// postgresSpellings is every way Postgres's uuid input reads id: a hyphen or none
// after each group of four digits, with and without braces, in either case.
func postgresSpellings(id string) []string {
	digits := strings.ReplaceAll(id, "-", "")
	var out []string
	for mask := range 1 << 7 {
		var b strings.Builder
		for group := range 8 {
			b.WriteString(digits[group*4 : group*4+4])
			if group < 7 && mask&(1<<group) != 0 {
				b.WriteByte('-')
			}
		}
		out = append(out, b.String(), "{"+b.String()+"}", strings.ToUpper(b.String()))
	}
	return out
}

// groupedByFour is a spelling Postgres reads and google/uuid does not.
func groupedByFour(id string) string {
	digits := strings.ReplaceAll(id, "-", "")
	groups := make([]string, 0, 8)
	for i := 0; i < len(digits); i += 4 {
		groups = append(groups, digits[i:i+4])
	}
	return strings.Join(groups, "-")
}

func bracedDigits(id string) string { return "{" + strings.ReplaceAll(id, "-", "") + "}" }

// TestEverySpellingPostgresReadsIsCanonical pins that the API reads an id as
// Postgres does: what the database would take for a row's key reaches every
// comparison in its one canonical form.
func TestEverySpellingPostgresReadsIsCanonical(t *testing.T) {
	ctx := context.Background()
	api := newDispatchAPI(t)

	const id = "0a1b2c3d-4e5f-4a7b-8c9d-0e1f2a3b4c5d"

	t.Run("REST-294 every spelling Postgres accepts reads as the canonical id", func(t *testing.T) {
		spellings := postgresSpellings(id)
		var stored []string
		require.NoError(t, api.db.Pool.QueryRow(ctx,
			`SELECT array_agg(s::uuid::text ORDER BY n) FROM unnest($1::text[]) WITH ORDINALITY AS t(s, n)`, spellings).Scan(&stored))
		require.Len(t, stored, len(spellings))
		for i, spelling := range spellings {
			require.Equal(t, id, stored[i], "postgres reads %q", spelling)
			got, ok := canonicalUUID(spelling)
			require.True(t, ok, "%q", spelling)
			require.Equal(t, id, got, "%q", spelling)
		}
	})

	t.Run("REST-294 text Postgres refuses is no id", func(t *testing.T) {
		digits := hex.EncodeToString(make([]byte, 16))
		for _, text := range []string{
			"", "{}", digits + "-", "-" + digits, "{" + digits, digits + "}", digits + digits,
			digits[:2] + "-" + digits[2:], digits[:4] + "--" + digits[4:], " " + id, id + " ",
			"{ " + id + "}", strings.Replace(id, "a", "g", 1), digits[:30],
		} {
			var out string
			require.Error(t, api.db.Pool.QueryRow(ctx, `SELECT $1::uuid::text`, text).Scan(&out), "postgres reads %q", text)
			_, ok := canonicalUUID(text)
			assert.False(t, ok, "%q", text)
		}
	})

	projectID := testutil.ID("uuid-spelling")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-uuid-spelling", Name: "spelling"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})
	spellings := map[string]func(string) string{"grouped by four": groupedByFour, "braced digits": bracedDigits}

	t.Run("REST-295 a job does not depend on itself, and a bare UUID names no job", func(t *testing.T) {
		depend := func(on string) *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/jobs/"+job.ID+"/dependencies", projectID, `{"depends_on_job_id":"`+on+`"}`)
		}
		itself := depend(public(domain.IDPrefixJob, job.ID))
		assert.Equal(t, http.StatusBadRequest, itself.Code, itself.Body.String())
		assert.Contains(t, itself.Body.String(), "job cannot depend on itself")
		for name, spell := range spellings {
			rec := depend(spell(job.ID))
			assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", name, rec.Body.String())
			assert.Contains(t, rec.Body.String(), store.MalformedIDMessage, name)
		}
		assert.Zero(t, api.count(t, `SELECT count(*) FROM job_dependencies WHERE job_id = $1`, job.ID))
	})

	t.Run("REST-296 a pipeline does not run itself, and a bare UUID names no pipeline", func(t *testing.T) {
		rec := api.internal(http.MethodPost, "/v2/pipelines", projectID, `{"project_id":"`+projectID+
			`","name":"self","slug":"self","steps":[{"step_ref":"work","step_type":"job","job_id":"`+job.ID+`"}]}`)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		pipelineID := jsonField(t, rec.Body.String(), "id")
		run := func(id string) *httptest.ResponseRecorder {
			return api.internal(http.MethodPatch, "/v2/pipelines/"+pipelineID, projectID,
				`{"steps":[{"step_ref":"work","step_type":"sub_pipeline","sub_pipeline_id":"`+id+`"}]}`)
		}

		itself := run(public(domain.IDPrefixPipeline, pipelineID))
		assert.Equal(t, http.StatusBadRequest, itself.Code, itself.Body.String())
		assert.Contains(t, itself.Body.String(), "cannot run its own pipeline")
		for name, spell := range spellings {
			rec = run(spell(pipelineID))
			assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", name, rec.Body.String())
			assert.Contains(t, rec.Body.String(), store.MalformedIDMessage, name)
		}
	})

	t.Run("REST-297 a resource policy names its resource by the public id only", func(t *testing.T) {
		grant := func(resource string) *httptest.ResponseRecorder {
			return api.internal(http.MethodPost, "/v2/resource-policies", projectID, `{"project_id":"`+projectID+
				`","resource_type":"job","resource_id":"`+resource+`","user_id":"user-spelling","actions":["jobs:read"]}`)
		}
		for name, spell := range spellings {
			rec := grant(spell(job.ID))
			assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", name, rec.Body.String())
		}
		assert.Zero(t, api.count(t, `SELECT count(*) FROM resource_policies WHERE user_id = 'user-spelling'`))

		made := grant(public(domain.IDPrefixJob, job.ID))
		require.Equal(t, http.StatusCreated, made.Code, made.Body.String())
		list := api.internal(http.MethodGet, "/v2/resource-policies?resource_type=job&resource_id="+job.ID, projectID, "")
		require.Equal(t, http.StatusOK, list.Code, list.Body.String())
		assert.Contains(t, list.Body.String(), "user-spelling")
	})
}
