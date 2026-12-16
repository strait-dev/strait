//go:build integration

package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

const bigInputSecret = "a-signing-secret-of-at-least-32-bytes-for-big-inputs"

// bigValueTake is specs/bigvalue as the trigger of a run with a large input walks it: the API reserves, sends and
// marks the value (hidden), and the transaction of the trigger takes it for the run, owner 1.
var bigValueTake = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "bigvalue", "BigValue.tla"),
	Config: filepath.Join("..", "..", "specs", "bigvalue", "BigValue.cfg"),
	Hidden: 3,
}

// bigInputAPI is a server with object storage and the workflows service, the queue that claims workflow runs, the
// engine that calls them, and a real serve() handler of the client behind an HTTP server, which reads values from
// the API over HTTP as a customer's code does.
type bigInputAPI struct {
	appRoleAPI

	s3      *blobfake.S3
	queue   *queue.PgQueQueue
	engine  *workflows.Engine
	project string
	key     string
	// workflow is the id of the workflow big-input.
	workflow string
	calls    int
}

func newBigInputAPI(t *testing.T) *bigInputAPI {
	t.Helper()
	base := newAppRoleAPI(t)
	a := &bigInputAPI{appRoleAPI: base, s3: blobfake.New(), project: testutil.ID("big-input")}
	objects, err := bigvalue.NewS3Objects(a.s3, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	scoped, ok := base.srv.txPool.(*store.ScopedPool)
	require.True(t, ok)
	values, err := bigvalue.New(scoped, objects, bigvalue.Options{})
	require.NoError(t, err)
	queries, ok := base.srv.store.(*store.Queries)
	require.True(t, ok)
	// The signing secret of an endpoint is kept encrypted.
	queries.SetSecretEncryptionKey("big-input-secret-encryption-key0")
	a.queue = newTriggerLimitPgQueQueue(t, base.db)
	service, err := workflows.New(workflows.Config{
		Store:    queries,
		CheckURL: func(context.Context, string) error { return nil },
		RunCreated: func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
			return a.queue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
				RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
			})
		},
	})
	require.NoError(t, err)
	a.srv = NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  queries, Queue: a.queue, TxPool: scoped, Values: values, Workflows: service,
	})
	closeOnCleanup(t, a.srv)
	apiServer := httptest.NewServer(a.srv)
	t.Cleanup(apiServer.Close)

	handler := workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{bigInputSecret}, API: apiServer.URL, HTTPClient: apiServer.Client(), CodeVersion: "v1",
		Workflows: map[string]workflowclient.Workflow{"big-input": func(_ *workflowclient.Context, input jsontext.Value) (any, error) {
			a.calls++
			sum := sha256.Sum256(input)
			return map[string]any{"size": len(input), "sha256": hex.EncodeToString(sum[:])}, nil
		}},
	})
	customer := httptest.NewServer(handler)
	t.Cleanup(customer.Close)

	a.engine, err = workflows.NewEngine(queries, workflows.EngineConfig{
		RunTokenKey: testJWTSigningKey, Client: &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()},
	})
	require.NoError(t, err)

	require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: a.project, OrgID: "org-big-input", Name: "big input"}))
	keyBody, err := json.Marshal(map[string]any{
		"project_id": a.project, "name": "big-input", "expires_in_days": 1,
		"scopes": []string{domain.ScopeWorkflowsWrite, domain.ScopeWorkflowsTrigger, domain.ScopeSecretsWrite},
	})
	require.NoError(t, err)
	a.key = answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v1/api-keys", a.project, string(keyBody)), http.StatusCreated).Key

	register, err := json.Marshal(map[string]any{
		"protocol": "1.0", "code_version": "v1", "url": customer.URL, "signing_secret": bigInputSecret,
		"workflows": []map[string]any{{"slug": "big-input"}},
	})
	require.NoError(t, err)
	a.workflow = a.register(t, string(register))
	return a
}

// register registers one workflow and returns its id.
func (a *bigInputAPI) register(t *testing.T, body string) string {
	t.Helper()
	reply := answered[RegisterWorkflowsResponse](t, a.send(http.MethodPost, "/v1/workflows/register", body), http.StatusOK)
	require.Len(t, reply.Workflows, 1)
	return reply.Workflows[0].WorkflowID
}

func (a *bigInputAPI) send(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	a.srv.ServeHTTP(rec, req)
	return rec
}

// inputOfSize is a JSON string of exactly size bytes.
func inputOfSize(size int) string { return `"` + strings.Repeat("x", size-2) + `"` }

func (a *bigInputAPI) workflowRuns(t *testing.T) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'workflow'`, a.project)
}

// runOnce claims the run from the queue and makes its call, as the executor does, and returns the run's result.
func (a *bigInputAPI) runOnce(t *testing.T, runID string) json.RawMessage {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var claimed []domain.JobRun
	for len(claimed) == 0 {
		var err error
		claimed, err = a.queue.DequeueN(t.Context(), 1)
		require.NoError(t, err)
		require.False(t, time.Now().After(deadline), "the run is never claimed")
		if len(claimed) == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	require.Equal(t, runID, claimed[0].ID)
	move, err := a.engine.RunCall(t.Context(), runID, claimed[0].ClaimGeneration)
	require.NoError(t, err)
	require.Equal(t, domain.RunStateCompleted, move.To, "the call ends the run: %s", move.Error)
	var result json.RawMessage
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT result FROM runs WHERE id = $1`, runID).Scan(&result))
	return result
}

// WFL-006: a workflow input of exactly 256 KB stays inline; one byte more goes to object storage, the run keeps
// payload_ref and owns the value, and the call carries input_ref, which the real client reads from the value route
// of the API; 10 MB is accepted the same way; 10 MB + 1 is refused with too_large, with no run row and nothing
// stored. The client gets the same bytes in every case.
func TestWFL006_WorkflowInputAtAndOverEachLimitEndToEnd(t *testing.T) {
	a := newBigInputAPI(t)
	trigger := func(input string) *httptest.ResponseRecorder {
		return a.send(http.MethodPost, "/v1/workflows/"+a.workflow+"/trigger", `{"payload":`+input+`}`)
	}
	want := func(input string) map[string]any {
		sum := sha256.Sum256([]byte(input))
		return map[string]any{"size": float64(len(input)), "sha256": hex.EncodeToString(sum[:])}
	}
	inputRef := func(t *testing.T, runID string) (payload, ref *string) {
		t.Helper()
		require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT payload::text, payload_ref::text FROM runs WHERE id = $1`, runID).
			Scan(&payload, &ref))
		return payload, ref
	}

	t.Run("WFL-006 an input of exactly 256 KB stays inline", func(t *testing.T) {
		input := inputOfSize(domain.InlineValueLimit)
		run := answered[WorkflowRunResponse](t, trigger(input), http.StatusCreated)
		payload, ref := inputRef(t, run.ID)
		assert.Nil(t, ref)
		require.NotNil(t, payload)
		assert.Len(t, *payload, domain.InlineValueLimit)
		assert.Empty(t, a.s3.Names(), "nothing goes to object storage")

		var got map[string]any
		require.NoError(t, json.Unmarshal(a.runOnce(t, run.ID), &got))
		assert.Equal(t, want(input), got)
	})

	t.Run("WFL-006 an input of 256 KB + 1 is a reference the client reads from the value route", func(t *testing.T) {
		var log tracelog.Log
		see := func(row string, owned int, owner string) tracelog.State {
			return tracelog.State{
				"row": map[string]any{"1": row}, "refs": map[string]any{"1": owned, "2": 0},
				"copies": map[string]any{"1": 0, "2": 0}, "owner": map[string]any{"1": owner, "2": "new"},
			}
		}
		log.See(see("none", 0, "new"))
		input := inputOfSize(domain.InlineValueLimit + 1)
		run := answered[WorkflowRunResponse](t, trigger(input), http.StatusCreated)
		assert.True(t, run.Created)
		payload, raw := inputRef(t, run.ID)
		assert.Nil(t, payload, "the row keeps no inline copy")
		require.NotNil(t, raw)
		var ref domain.ValueRef
		require.NoError(t, json.Unmarshal([]byte(*raw), &ref))
		sum := sha256.Sum256([]byte(input))
		assert.Equal(t, int64(len(input)), ref.Size)
		assert.Equal(t, hex.EncodeToString(sum[:]), ref.SHA256, "the value holds the bytes as the caller sent them")
		id, err := store.BigValueID(a.project, ref.Key)
		require.NoError(t, err)
		var state string
		var owners int
		require.NoError(t, a.db.Pool.QueryRow(t.Context(), `
			SELECT v.state, (SELECT count(*) FROM big_value_refs x WHERE x.value_id = v.id AND x.owner_kind = 'run' AND x.owner_id = $2)
			FROM big_values v WHERE v.id = $1`, id, run.ID).Scan(&state, &owners))
		assert.Equal(t, "used", state)
		assert.Equal(t, 1, owners, "the run owns its input")
		assert.Len(t, a.s3.Names(), 1)
		require.NoError(t, log.Do("Take", func() (tracelog.State, error) { return see(state, owners, "here"), nil }, 1, 1))

		calls := a.calls
		var got map[string]any
		require.NoError(t, json.Unmarshal(a.runOnce(t, run.ID), &got))
		assert.Equal(t, want(input), got, "the code gets the bytes that were sent")
		assert.Equal(t, calls+1, a.calls)
		log.See(see(state, owners, "here"))
		tracelog.Conform(t, &log, bigValueTake)
	})

	t.Run("WFL-006 an input of exactly 10 MB is accepted", func(t *testing.T) {
		input := inputOfSize(int(domain.MaxValueSize))
		run := answered[WorkflowRunResponse](t, trigger(input), http.StatusCreated)
		_, raw := inputRef(t, run.ID)
		require.NotNil(t, raw)
		var got map[string]any
		require.NoError(t, json.Unmarshal(a.runOnce(t, run.ID), &got))
		assert.Equal(t, want(input), got)
	})

	t.Run("WFL-006 an input of 10 MB + 1 is refused and writes nothing", func(t *testing.T) {
		runs, objects := a.workflowRuns(t), len(a.s3.Names())
		rec := trigger(inputOfSize(int(domain.MaxValueSize) + 1))
		assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), workflows.CodeTooLarge)
		assert.Equal(t, runs, a.workflowRuns(t), "no run row")
		assert.Len(t, a.s3.Names(), objects, "nothing is stored")
	})

	t.Run("WFL-006 an input the schema refuses stores nothing", func(t *testing.T) {
		register, err := json.Marshal(map[string]any{
			"protocol": "1.0", "code_version": "v2", "url": "https://example.com/strict", "signing_secret": bigInputSecret,
			"workflows": []map[string]any{{"slug": "strict", "input_schema": map[string]any{"type": "object"}}},
		})
		require.NoError(t, err)
		strict := a.register(t, string(register))
		runs, objects := a.workflowRuns(t), len(a.s3.Names())
		rec := a.send(http.MethodPost, "/v1/workflows/"+strict+"/trigger", `{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`)
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "payload")
		rec = a.send(http.MethodPost, "/v1/workflows/"+uuid.NewString()+"/trigger", `{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`)
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Equal(t, runs, a.workflowRuns(t))
		assert.Len(t, a.s3.Names(), objects, "a trigger refused before the upload stores nothing")
	})

	t.Run("WFL-006 a repeated trigger with a large input returns the first run", func(t *testing.T) {
		body := `{"idempotency_key":"big-once","payload":` + inputOfSize(domain.InlineValueLimit+10) + `}`
		first := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v1/workflows/"+a.workflow+"/trigger", body), http.StatusCreated)
		again := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v1/workflows/"+a.workflow+"/trigger", body), http.StatusCreated)
		assert.Equal(t, first.ID, again.ID)
		assert.True(t, first.Created)
		assert.False(t, again.Created)
	})
}

// WFL-006: a server without object storage keeps the 256 KB limit of an inline input: one byte more is refused
// with too_large and no run is created.
func TestWFL006_WithoutObjectStorageALargeWorkflowInputIsRefused(t *testing.T) {
	a := newBigInputAPI(t)
	queries, ok := a.srv.store.(*store.Queries)
	require.True(t, ok)
	scoped, ok := a.srv.txPool.(*store.ScopedPool)
	require.True(t, ok)
	plain := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  queries, Queue: a.queue, TxPool: scoped, Workflows: a.srv.workflows,
	})
	closeOnCleanup(t, plain)
	runs := a.workflowRuns(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/workflows/"+a.workflow+"/trigger",
		strings.NewReader(`{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`))
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	plain.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), workflows.CodeTooLarge)
	assert.Equal(t, runs, a.workflowRuns(t))
	assert.Empty(t, a.s3.Names())
}
