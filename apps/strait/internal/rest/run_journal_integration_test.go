//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// journalReader sends requests with a key of the project that has the scopes, bound to the environment when one is
// given.
func (a *bigInputAPI) journalReader(t *testing.T, project, environmentID string, scopes ...string) func(path string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": project, "name": "journal", "expires_in_days": 1, "scopes": scopes, "environment_id": environmentID,
	})
	require.NoError(t, err)
	key := answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v2/api-keys", project, string(body)), http.StatusCreated).Key
	return func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+key)
		rec := httptest.NewRecorder()
		publicidtest.Customer(a.srv).ServeHTTP(rec, req)
		return rec
	}
}

// REST-591: a key that only reads runs gets the journal of a workflow run as a call of the run gets it, with the
// large values it names, and nothing of a run it may not read.
func TestRunJournal_REST591(t *testing.T) {
	a := newBigInputAPI(t)
	a.invokeInput = `{"order":1}`
	run := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.parent+"/trigger", `{"payload":{}}`), http.StatusCreated).ID
	a.call(t, run, domain.RunStateWaiting)

	// The code left an open invoke. The other rows a replay needs are a try that failed, two defers and a large result.
	large := []byte(inputOfSize(domain.InlineValueLimit + 1))
	ref, err := a.srv.values.Save(t.Context(), store.RunValueOwner(a.project, run), large)
	require.NoError(t, err)
	refJSON, err := json.Marshal(ref)
	require.NoError(t, err)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := a.db.Pool.Exec(t.Context(), sql, args...)
		require.NoError(t, err, sql)
	}
	const insert = `INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state, `
	exec(insert+`result_ref) VALUES ($1, gen_random_uuid(), $2, 0, 1, '', 'big', 'run', 'completed', $3)`, run, a.project, string(refJSON))
	exec(insert+`attempt, next_try_at, error) VALUES ($1, gen_random_uuid(), $2, 0, 1, '', 'flaky', 'run', 'running', 2,
		now() + interval '1 hour', '{"message":"no"}')`, run, a.project)
	exec(insert+`defer_order, result) VALUES ($1, gen_random_uuid(), $2, 0, 1, '', 'undo-a', 'defer', 'completed', 2, 'null'),
		($1, gen_random_uuid(), $2, 0, 1, '', 'undo-b', 'defer', 'completed', 1, '{"run_id":"`+run+`"}')`, run, a.project)

	read := a.journalReader(t, a.project, "", domain.PermissionRunsRead)
	journal := "/v2/runs/" + run + "/journal"
	value := "/v2/runs/" + run + "/values/" + path.Base(ref.Key)

	t.Run("REST-591 the journal is the one a call of the run reads", func(t *testing.T) {
		queries, ok := a.srv.store.(*store.Queries)
		require.True(t, ok)
		want, err := workflows.NewSaver(queries).ReadSteps(t.Context(), workflows.Caller{RunID: run, ProjectID: a.project}, "", nil)
		require.NoError(t, err)

		rec := read(journal)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var got RunJournal
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		byName := map[string]workflows.JournalStep{}
		for _, page := range [][]workflows.JournalStep{want.Steps, got.Steps} {
			for i := range page {
				if page[i].RetryInMs != nil { // Counted from each answer.
					assert.InDelta(t, 3_600_000, *page[i].RetryInMs, 60_000)
					page[i].RetryInMs = nil
				}
				byName[page[i].Name] = page[i]
			}
		}
		testutil.AssertEqual(t, want.Steps, got.Steps)
		assert.Empty(t, got.Next)
		require.Len(t, got.Steps, 5)
		assert.Equal(t, []int{2, 1}, []int{byName["undo-a"].Order, byName["undo-b"].Order})
		assert.Equal(t, "null", string(byName["undo-a"].Result), "null is not the same as no result")
		assert.Nil(t, byName["big"].Result)
		require.NotNil(t, byName["big"].ResultRef)
		assert.Equal(t, ref, *byName["big"].ResultRef)
		require.NotNil(t, byName["child"].Child)
		assert.Equal(t, workflows.StepWaiting, byName["child"].State)
	})

	t.Run("REST-591 the pages follow each other", func(t *testing.T) {
		exec(`UPDATE workflow_run_steps SET result = $2::text::json, result_size = $3 WHERE run_id = $1 AND kind = 'defer'`,
			run, inputOfSize(workflows.MaxSaveBytes), workflows.MaxSaveBytes)
		var names []string
		after, pages := "", 0
		for {
			rec := read(journal + "?after=" + after)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var page RunJournal
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
			for i := range page.Steps {
				names = append(names, page.Steps[i].Name)
			}
			if pages++; page.Next == "" {
				break
			}
			require.Less(t, pages, 10)
			after = page.Next
		}
		assert.Greater(t, pages, 1)
		assert.ElementsMatch(t, []string{"big", "flaky", "undo-a", "undo-b", "child"}, names)
		assert.Equal(t, http.StatusBadRequest, read(journal+"?after=nope").Code)
	})

	t.Run("REST-591 a large value has the bytes that were stored", func(t *testing.T) {
		rec := read(value)
		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, string(large), rec.Body.String())
		assert.Equal(t, ref.SHA256, rec.Header().Get("Strait-Value-Sha256"))
		assert.True(t, strings.HasPrefix(rec.Header().Get("Content-Disposition"), "attachment; "))
	})

	t.Run("REST-591 nothing shows a caller a run it may not read", func(t *testing.T) {
		env := &domain.Environment{Name: "staging", Slug: "staging"}
		require.NoError(t, a.admin.CreateEnvironment(t.Context(), testProjectScope(t, a.project), env))
		other := testutil.ID("journal-other")
		require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: other, OrgID: "org-big-input", Name: "other"}))
		for name, tc := range map[string]struct {
			read func(string) *httptest.ResponseRecorder
			want int
		}{
			"another project":     {a.journalReader(t, other, "", domain.PermissionRunsRead), http.StatusNotFound},
			"another environment": {a.journalReader(t, a.project, env.ID, domain.PermissionRunsRead), http.StatusNotFound},
			"no runs:read":        {a.journalReader(t, a.project, "", domain.PermissionJobsRead), http.StatusForbidden},
		} {
			for _, path := range []string{journal, value} {
				rec := tc.read(path)
				assert.Equal(t, tc.want, rec.Code, "%s: %s: %s", name, path, rec.Body)
				assert.Empty(t, rec.Header().Get("Content-Disposition"), name)
			}
		}
	})

	t.Run("REST-591 a value of another run of the project is not found", func(t *testing.T) {
		sibling := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":{}}`), http.StatusCreated).ID
		assert.Equal(t, http.StatusNotFound, read("/v2/runs/"+sibling+"/values/"+path.Base(ref.Key)).Code)
		assert.Equal(t, http.StatusNotFound, read("/v2/runs/"+run+"/values/"+domain.NewIDString()).Code)
	})
}
