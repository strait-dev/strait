//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

const bigResultTokenKey = "big-result-token-key-of-at-least-32-chars"

// bigResultEnv serves the step routes of workflows and the value routes of a run over one HTTP server, on a real
// database and the S3 adapter over blobfake, so the real client saves and reads large step results end to end.
// The value routes stand in for those of internal/rest: the same bigvalue calls, bound to the run of the token.
type bigResultEnv struct {
	*branchDB

	values *bigvalue.Values
	saver  *workflows.Saver
	server *httptest.Server
}

func newBigResultEnv(t *testing.T) *bigResultEnv {
	t.Helper()
	b := newBranchDB(t)
	objects, err := bigvalue.NewS3Objects(blobfake.New(), bigvalue.S3Options{Bucket: "values", KMSKeyID: "alias/values"})
	require.NoError(t, err)
	values, err := bigvalue.New(store.NewScopedPool(b.pool, b.pool, false), objects, bigvalue.Options{})
	require.NoError(t, err)
	e := &bigResultEnv{branchDB: b, values: values, saver: workflows.NewSaver(b.q)}
	steps := workflows.NewStepRoutes(e.saver, bigResultTokenKey)
	r := chi.NewRouter()
	r.Post("/v2/sdk/runs/{runID}/steps", steps.Save)
	r.Get("/v2/sdk/runs/{runID}/steps", steps.Read)
	r.Post("/v2/sdk/runs/{runID}/values", e.upload)
	r.Get("/v2/sdk/runs/{runID}/values/{id}", e.download)
	e.server = httptest.NewServer(r)
	t.Cleanup(e.server.Close)
	return e
}

// owner is the run of the request's call token, or false after an answer.
func (e *bigResultEnv) owner(w http.ResponseWriter, r *http.Request) (bigvalue.Owner, bool) {
	token, err := workflows.ParseCallToken(bigResultTokenKey, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), time.Now)
	if err != nil || token.Subject != chi.URLParam(r, "runID") {
		w.WriteHeader(http.StatusUnauthorized)
		return bigvalue.Owner{}, false
	}
	return bigvalue.Run(token.ProjectID, token.Subject), true
}

func (e *bigResultEnv) upload(w http.ResponseWriter, r *http.Request) {
	run, ok := e.owner(w, r)
	if !ok {
		return
	}
	ref, err := e.values.Put(r.Context(), run, r.ContentLength, r.Header.Get("Strait-Value-Sha256"), r.Body)
	if err != nil {
		w.WriteHeader(http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(ref)
}

func (e *bigResultEnv) download(w http.ResponseWriter, r *http.Request) {
	run, ok := e.owner(w, r)
	if !ok {
		return
	}
	ref, err := e.values.Resolve(r.Context(), run, store.BigValueKey(run.ProjectID, chi.URLParam(r, "id")))
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	data, err := e.values.Load(r.Context(), run, ref)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_, _ = w.Write(data)
}

// call runs one call of the run under claim with the real client over HTTP, with the journal as Strait reads it.
func (e *bigResultEnv) call(t *testing.T, run string, claim int64, workflow workflowclient.Workflow) *workflowclient.Outcome {
	t.Helper()
	now := time.Now()
	token, err := workflows.SignCallToken(bigResultTokenKey, workflows.CallToken{
		RunTokenClaims: straitcrypto.RunTokenClaims{RegisteredClaims: jwt.RegisteredClaims{Subject: run}, Attempt: 1, Claim: claim},
		ProjectID:      e.project, MaxSteps: 1000,
	}, now, now.Add(5*time.Minute))
	require.NoError(t, err)
	page, err := e.saver.ReadSteps(t.Context(), workflows.Caller{RunID: run, ProjectID: e.project}, "", nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(page.Steps)
	require.NoError(t, err)
	var journal []workflowclient.Row
	require.NoError(t, json.Unmarshal(encoded, &journal))

	call := &workflowclient.Call{
		Protocol: workflowclient.Version, RunID: run, Workflow: "big", CodeVersion: "v1", Claim: claim, Attempt: 1,
		IdempotencyKey: "ik", BudgetMS: 20_000, TimeoutMS: 60_000, Journal: journal, Steps: len(journal),
		Limits: workflowclient.CallLimits{InlineBytes: workflows.InlineBytes, Steps: 1000, Branches: 200},
	}
	transport := &workflowclient.HTTPTransport{API: e.server.URL, Client: e.server.Client(), RunID: run, Token: token}
	return workflowclient.Execute(t.Context(), call, workflow, workflowclient.Env{Transport: transport}, now)
}

// A step result of 300 KB is over the inline limit: the client uploads it and saves its reference, the server takes
// the value for the run in the transaction of the save, and the next call gets the reference in its journal, reads
// the value and goes on with the same bytes without running the step again.
func TestBigStepResult_SavedReplayedAndReadBack(t *testing.T) {
	t.Parallel()
	e := newBigResultEnv(t)
	run := e.run(t)
	big := jsontext.Value(`{"rows":"` + strings.Repeat("x", 300<<10) + `"}`)

	t.Run("WFL-048 a step result of 300 KB is saved by reference", func(t *testing.T) {
		out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			return c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return big, nil })
		})
		require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)

		row := e.rows(t, run)[domain.StepKey("", "big", 0)]
		assert.Nil(t, row.Result, "the result is not inline")
		require.NotNil(t, row.ResultRef)
		var ref domain.ValueRef
		require.NoError(t, json.Unmarshal(row.ResultRef, &ref))
		assert.Equal(t, int64(len(big)), ref.Size)
		var state string
		require.NoError(t, e.pool.QueryRow(t.Context(), `
			SELECT v.state FROM big_values v JOIN big_value_refs x ON x.value_id = v.id
			WHERE x.owner_kind = 'run' AND x.owner_id = $1`, run).Scan(&state))
		assert.Equal(t, "used", state, "the run owns the value of its step")
	})

	t.Run("WFL-051 a replay reads the value back and the next step sees the same bytes", func(t *testing.T) {
		_, err := e.pool.Exec(t.Context(), `UPDATE run_attempts SET claim_generation = 2 WHERE run_id = $1`, run)
		require.NoError(t, err)
		var seen jsontext.Value
		out := e.call(t, run, 2, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			value, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) {
				t.Error("a saved step runs again")
				return nil, nil
			})
			if err != nil {
				return nil, err
			}
			seen = value
			return c.Run("after", func(context.Context, workflowclient.StepInfo) (any, error) { return len(value), nil })
		})
		require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
		assert.Equal(t, string(big), string(seen))
		assert.JSONEq(t, strconv.Itoa(len(big)), string(e.rows(t, run)[domain.StepKey("", "after", 0)].Result))
	})
}

// A save whose reference names a value the run cannot use is refused value_missing over HTTP, and saves nothing:
// a key under which nothing is stored, and a value another project uploaded.
func TestBigStepResult_RefusedReferences_WFL048(t *testing.T) {
	t.Parallel()
	e := newBigResultEnv(t)
	other := &branchDB{pool: e.pool, url: e.url, q: e.q, project: uuid.NewString()}
	require.NoError(t, e.q.CreateProject(t.Context(), &domain.Project{ID: other.project, OrgID: "org-other", Name: "other"}))
	foreignRun := other.run(t)
	foreign, err := e.values.Save(t.Context(), bigvalue.Run(other.project, foreignRun), []byte(`{"secret":true}`))
	require.NoError(t, err)
	own, err := e.values.Save(t.Context(), bigvalue.Run(e.project, e.run(t)), []byte(`{"secret":true}`))
	require.NoError(t, err)

	for name, ref := range map[string]domain.ValueRef{
		"WFL-048 a missing value is refused value_missing":                 {Key: store.BigValueKey(e.project, uuid.NewString()), Size: foreign.Size, SHA256: foreign.SHA256},
		"WFL-048 a value of another project is refused value_missing":      foreign,
		"WFL-048 a value of another run of the project is refused as well": own,
	} {
		t.Run(name, func(t *testing.T) {
			run := e.run(t)
			body, err := json.Marshal(map[string]any{"met": 0, "steps": []any{map[string]any{
				"name": "big", "type": "run", "state": "completed", "result_ref": ref,
			}}})
			require.NoError(t, err)
			now := time.Now()
			token, err := workflows.SignCallToken(bigResultTokenKey, workflows.CallToken{
				RunTokenClaims: straitcrypto.RunTokenClaims{RegisteredClaims: jwt.RegisteredClaims{Subject: run}, Attempt: 1, Claim: 1},
				ProjectID:      e.project,
			}, now, now.Add(time.Minute))
			require.NoError(t, err)
			transport := &workflowclient.HTTPTransport{API: e.server.URL, Client: e.server.Client(), RunID: run, Token: token}
			status, answer, err := transport.Save(t.Context(), body)
			require.NoError(t, err)
			assert.Equal(t, http.StatusUnprocessableEntity, status, string(answer))
			assert.Contains(t, string(answer), `"value_missing"`)
			assert.Empty(t, e.rows(t, run), "nothing is saved")
		})
	}
}

// sized is a JSON string of exactly n bytes.
func sized(n int) jsontext.Value { return jsontext.Value(`"` + strings.Repeat("x", n-2) + `"`) }

// A result of exactly 10 MB is saved by reference like any large one. One byte more is not uploaded: the client
// saves the step failed with strait.value_too_large, which is not tried again, and nothing reaches object storage.
func TestBigStepResult_AtAndOverTheCap(t *testing.T) {
	t.Parallel()
	e := newBigResultEnv(t)

	t.Run("WFL-049 a step result of exactly 10 MB is saved by reference", func(t *testing.T) {
		run := e.run(t)
		value := sized(domain.MaxValueSize)
		out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return value, nil })
			return nil, err
		})
		require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
		row := e.rows(t, run)[domain.StepKey("", "big", 0)]
		require.NotNil(t, row.ResultRef)
		var ref domain.ValueRef
		require.NoError(t, json.Unmarshal(row.ResultRef, &ref))
		assert.Equal(t, int64(domain.MaxValueSize), ref.Size)
	})

	t.Run("WFL-050 a step result of 10 MB + 1 byte fails the step and stores nothing", func(t *testing.T) {
		run := e.run(t)
		value := sized(domain.MaxValueSize + 1)
		out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return value, nil })
			return nil, err
		})
		require.Equal(t, workflowclient.OutcomeFailed, out.Outcome, "%+v", out)
		row := e.rows(t, run)[domain.StepKey("", "big", 0)]
		assert.Equal(t, store.StepStateFailed, row.State, "the step is not tried again")
		assert.Nil(t, row.ResultRef)
		assert.Equal(t, "strait.value_too_large", errorType(t, row))
		var values int
		require.NoError(t, e.pool.QueryRow(t.Context(), `SELECT count(*) FROM big_values WHERE run_id = $1`, run).Scan(&values))
		assert.Zero(t, values, "nothing was uploaded")
	})
}

// A result up to the inline limit, 256 KiB of JSON text, is kept in the row and has no reference.
func TestBigStepResult_InlineUpToTheLimit(t *testing.T) {
	t.Parallel()
	e := newBigResultEnv(t)
	for name, size := range map[string]int{
		"WFL-046 a step result of 1 KB is stored inline":                  1 << 10,
		"WFL-047 a step result of exactly 256 KB is stored inline":        domain.InlineValueLimit,
		"WFL-048 a step result of 256 KB + 1 byte is stored by reference": domain.InlineValueLimit + 1,
	} {
		t.Run(name, func(t *testing.T) {
			run := e.run(t)
			value := sized(size)
			out := e.call(t, run, 1, func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
				_, err := c.Run("s", func(context.Context, workflowclient.StepInfo) (any, error) { return value, nil })
				return nil, err
			})
			require.Equal(t, workflowclient.OutcomeCompleted, out.Outcome, "%+v", out)
			row := e.rows(t, run)[domain.StepKey("", "s", 0)]
			if size <= domain.InlineValueLimit {
				assert.Nil(t, row.ResultRef)
				assert.Equal(t, string(value), string(row.Result))
				return
			}
			assert.Nil(t, row.Result)
			assert.NotNil(t, row.ResultRef)
		})
	}
}
