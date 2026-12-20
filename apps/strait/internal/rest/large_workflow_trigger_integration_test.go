//go:build integration

package rest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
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

// bigValueOpenInvoke is specs/bigvalue, BigValueInvoke, as an invoke with a large input walks it end to end: owner 1
// is the parent, which uploads the input in its call (Reserve, Land and MarkStored are hidden in that call) and
// opens the invoke, and owner 2 the child the timer starts.
var bigValueOpenInvoke = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "bigvalue", "BigValue.tla"),
	Config: filepath.Join("..", "..", "specs", "bigvalue", "BigValueInvoke.cfg"),
	Hidden: 3,
}

// bigInputAPI is a server with object storage, the workflows service and the step routes of workflow runs, the queue
// that claims workflow runs, the engine that calls them, and a real serve() handler of the client behind an HTTP
// server, which saves steps and reads and writes values through the API over HTTP as a customer's code does.
type bigInputAPI struct {
	appRoleAPI

	s3    *blobfake.S3
	queue *queue.PgQueQueue
	// trigger is the trigger pool of newBigInputAPIOn, nil without one.
	trigger *pgxpool.Pool
	engine  *workflows.Engine
	project string
	key     string
	// workflow is the id of the workflow big-input, and parent the id of big-parent, which invokes big-child with
	// invokeInput.
	workflow, parent string
	invokeInput      string
	calls            int
	// childInputs are the inputs big-child got, one per call.
	childInputs []string
}

func newBigInputAPI(t *testing.T) *bigInputAPI {
	t.Helper()
	return newBigInputAPIOn(t, false)
}

// newBigInputAPIOn is newBigInputAPI, with a trigger pool apart from the server's own pool when triggerPool is set,
// as the API of a deployment with DB_TRIGGER_MAX_CONNS has. The trigger pool is in the field trigger.
func newBigInputAPIOn(t *testing.T, triggerPool bool) *bigInputAPI {
	t.Helper()
	base := newAppRoleAPI(t)
	a := &bigInputAPI{appRoleAPI: base, s3: blobfake.New(), project: testutil.ID("big-input")}
	objects, err := bigvalue.NewS3Objects(a.s3, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	scoped, ok := base.srv.txPool.(*store.ScopedPool)
	require.True(t, ok)
	if triggerPool {
		a.trigger = appRolePool(t, base.db.ConnStr)
		scoped.WithTriggerPool(a.trigger)
	}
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
	withRunControls(t, a.srv)
	a.srv.SetWorkflowStepRoutes(workflows.NewStepRoutes(workflows.NewSaver(queries), testJWTSigningKey))
	apiServer := httptest.NewServer(a.srv)
	t.Cleanup(apiServer.Close)

	handler := workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{bigInputSecret}, API: apiServer.URL, HTTPClient: apiServer.Client(), CodeVersion: "v1",
		Workflows: map[string]workflowclient.Workflow{
			"big-input": func(_ *workflowclient.Context, input jsontext.Value) (any, error) {
				a.calls++
				return inputSummary(input), nil
			},
			"big-parent": func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
				return c.Invoke("child", workflowclient.Target{Kind: "workflow", Slug: "big-child"}, jsontext.Value(a.invokeInput), 0)
			},
			"big-child": func(_ *workflowclient.Context, input jsontext.Value) (any, error) {
				a.childInputs = append(a.childInputs, string(input))
				return inputSummary(input), nil
			},
		},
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
		"scopes": []string{domain.PermissionWorkflowsWrite, domain.PermissionWorkflowsTrigger, domain.PermissionSecretsWrite},
	})
	require.NoError(t, err)
	a.key = answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v2/api-keys", a.project, string(keyBody)), http.StatusCreated).Key

	register, err := json.Marshal(map[string]any{
		"protocol": "1.0", "code_version": "v1", "url": customer.URL, "signing_secret": bigInputSecret,
		"workflows": []map[string]any{{"slug": "big-input"}, {"slug": "big-parent"}, {"slug": "big-child"}},
	})
	require.NoError(t, err)
	ids := a.register(t, string(register))
	a.workflow, a.parent = ids["big-input"], ids["big-parent"]
	return a
}

// inputSummary is what a workflow of the harness returns of its input: its size and hash.
func inputSummary(input jsontext.Value) map[string]any {
	sum := sha256.Sum256(input)
	return map[string]any{"size": len(input), "sha256": hex.EncodeToString(sum[:])}
}

// register registers the workflows of body and returns their ids by slug.
func (a *bigInputAPI) register(t *testing.T, body string) map[string]string {
	t.Helper()
	reply := answered[RegisterWorkflowsResponse](t, a.send(http.MethodPost, "/v2/workflows/register", body), http.StatusOK)
	ids := map[string]string{}
	for _, w := range reply.Workflows {
		ids[w.Slug] = w.WorkflowID
	}
	return ids
}

func (a *bigInputAPI) send(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

// inputOfSize is a JSON string of exactly size bytes.
func inputOfSize(size int) string { return `"` + strings.Repeat("x", size-2) + `"` }

// call claims the run from the queue, makes its call as the executor does, and requires the move it ends with. A run
// that is due but has no ready event yet, such as a child or a parent whose wait ended, gets it first, as from the
// leader of due runs.
func (a *bigInputAPI) call(t *testing.T, runID string, to domain.RunStateName) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var claimed []domain.JobRun
	for len(claimed) == 0 {
		_, err := a.queue.ActivateDueRuns(t.Context(), 100)
		require.NoError(t, err)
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
	require.Equal(t, to, move.To, "the call ends with another move: %s", move.Error)
}

// fireTimer fires one timer of a workflow wait, as the timer driver does, and requires that it was armed and due.
func (a *bigInputAPI) fireTimer(t *testing.T, kind store.TimerKind, subject string) {
	t.Helper()
	queries, ok := a.srv.store.(*store.Queries)
	require.True(t, ok)
	taken, err := workflows.NewWaitTimers(queries, nil, nil).FireTaken(t.Context(),
		func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeTimers(ctx, []store.Timer{{Kind: kind, SubjectID: subject, ProjectID: a.project}})
		})
	require.NoError(t, err)
	require.Len(t, taken, 1, "the %s timer of %s is armed and due", kind, subject)
}

func (a *bigInputAPI) workflowRuns(t *testing.T) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'workflow'`, a.project)
}

// runOnce claims the run from the queue and makes its call, as the executor does, and returns the run's result.
func (a *bigInputAPI) runOnce(t *testing.T, runID string) json.RawMessage {
	t.Helper()
	a.call(t, runID, domain.RunStateCompleted)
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
	// A trigger the database admission control sheds is answered 429 with Retry-After, and a client sends it again,
	// as the real client does: a loaded test database sheds a 10 MB trigger now and then.
	trigger := func(input string) *httptest.ResponseRecorder {
		for attempt := 1; ; attempt++ {
			rec := a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":`+input+`}`)
			if rec.Code != http.StatusTooManyRequests || attempt == 5 {
				return rec
			}
			time.Sleep(time.Second)
		}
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
		strict := a.register(t, string(register))["strict"]
		runs, objects := a.workflowRuns(t), len(a.s3.Names())
		rec := a.send(http.MethodPost, "/v2/workflows/"+strict+"/trigger", `{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`)
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "payload")
		rec = a.send(http.MethodPost, "/v2/workflows/"+domain.NewIDString()+"/trigger", `{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`)
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		assert.Equal(t, runs, a.workflowRuns(t))
		assert.Len(t, a.s3.Names(), objects, "a trigger refused before the upload stores nothing")
	})

	// WFL-002: a repeat of a trigger with a large input finds the run of its key before the upload, as a job trigger
	// does: it returns the first run and stores no second copy of the input.
	t.Run("WFL-006 WFL-002 a repeated trigger with a large input returns the first run and uploads nothing", func(t *testing.T) {
		values := func() int {
			return a.count(t, `SELECT count(*) FROM big_values WHERE project_id = $1`, a.project)
		}
		body := `{"idempotency_key":"big-once","payload":` + inputOfSize(domain.InlineValueLimit+10) + `}`
		first := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", body), http.StatusCreated)
		runs, objects, rows := a.workflowRuns(t), len(a.s3.Names()), values()
		again := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", body), http.StatusCreated)
		assert.Equal(t, first.ID, again.ID)
		assert.True(t, first.Created)
		assert.False(t, again.Created)
		assert.Equal(t, runs, a.workflowRuns(t), "no second run")
		assert.Len(t, a.s3.Names(), objects, "the repeat uploads nothing")
		assert.Equal(t, rows, values(), "the repeat reserves no value")

		header := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger",
			strings.NewReader(`{"payload":`+inputOfSize(domain.InlineValueLimit+10)+`}`))
		header.Header.Set("Authorization", "Bearer "+a.key)
		header.Header.Set("Content-Type", "application/json")
		header.Header.Set("Idempotency-Key", "big-once")
		rec := httptest.NewRecorder()
		publicidtest.Customer(a.srv).ServeHTTP(rec, header)
		byHeader := answered[WorkflowRunResponse](t, rec, http.StatusCreated)
		assert.Equal(t, first.ID, byHeader.ID, "the key in a header finds the same run")
		assert.Len(t, a.s3.Names(), objects)

		refused := a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger",
			`{"idempotency_key":"big-once","payload":`+inputOfSize(int(domain.MaxValueSize)+1)+`}`)
		assert.Equal(t, http.StatusRequestEntityTooLarge, refused.Code, "a repeat is held to the limits a first trigger is")
	})
}

// A large workflow trigger holds the limits of the run it is about to create before it uploads the input, as a job
// trigger takes its admission first: a project at its run quota is answered 429 and nothing is stored.
func TestWFL254_ALargeWorkflowTriggerAtTheRunQuotaUploadsNothing(t *testing.T) {
	a := newBigInputAPI(t)
	trigger := func(payload string) *httptest.ResponseRecorder {
		return a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":`+payload+`}`)
	}
	values := func() int {
		return a.count(t, `SELECT count(*) FROM big_values WHERE project_id = $1`, a.project)
	}
	answered[WorkflowRunResponse](t, trigger(`{"small":true}`), http.StatusCreated)
	// The quota lives in the project's settings row, which the admission lock takes.
	_, err := a.db.Pool.Exec(t.Context(), `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 1)
		ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = 1`, a.project)
	require.NoError(t, err)
	a.srv.quotaCache = newQuotaCache(time.Minute, func(_ context.Context, projectID string) (*store.ProjectQuota, error) {
		return &store.ProjectQuota{ProjectID: projectID, MaxQueuedRuns: 1}, nil
	})
	runs, objects, rows := a.workflowRuns(t), len(a.s3.Names()), values()

	rec := trigger(inputOfSize(domain.InlineValueLimit + 1))
	assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "quota")
	assert.Equal(t, runs, a.workflowRuns(t), "no run row")
	assert.Len(t, a.s3.Names(), objects, "nothing is uploaded")
	assert.Equal(t, rows, values(), "no value is reserved")

	small := trigger(`{"small":true}`)
	assert.Equal(t, http.StatusTooManyRequests, small.Code, "an inline input is held to the same quota")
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
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger",
		strings.NewReader(`{"payload":`+inputOfSize(domain.InlineValueLimit+1)+`}`))
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	publicidtest.Customer(plain).ServeHTTP(rec, req)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), workflows.CodeTooLarge)
	assert.Equal(t, runs, a.workflowRuns(t))
	assert.Empty(t, a.s3.Names())
}

// WFL-006: the input of an invoke over the inline limit, end to end with the real client. The parent's code invokes a
// child workflow with an input of 256 KB + 1: the client uploads it to the value route in the parent's call and saves
// the invoke with input_ref over the step route, and the opening makes the parent its owner. The invoke timer starts
// the child, which owns the value too and gets payload_ref; the child's call carries input_ref, the client reads it
// from the value route, and the child's code gets the same bytes. The child's end wakes the parent, which ends with
// the child's output. Recorded against specs/bigvalue, BigValueInvoke: OpenInvoke, then StartChild.
func TestConform_WFL006_AnInvokedWorkflowGetsALargeInputEndToEnd(t *testing.T) {
	a := newBigInputAPI(t)
	a.invokeInput = inputOfSize(domain.InlineValueLimit + 1)
	var log tracelog.Log
	var valueID, child string
	refs, owner, pending := map[string]any{"1": 0, "2": 0, "3": 0}, map[string]any{"1": "new", "2": "new", "3": "new"}, 0
	owns := func(runID string) int {
		if runID == "" {
			return 0
		}
		return a.count(t, `SELECT count(*) FROM big_value_refs WHERE value_id = $1 AND owner_kind = 'run' AND owner_id = $2`,
			valueID, runID)
	}
	see := func(parent string) tracelog.State {
		row := "none"
		if valueID != "" {
			require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT state FROM big_values WHERE id = $1`, valueID).Scan(&row))
			refs["1"], refs["2"] = owns(parent), owns(child)
		}
		return tracelog.State{
			"row": map[string]any{"1": row}, "refs": maps.Clone(refs), "copies": map[string]any{"1": 0, "2": 0, "3": 0},
			"owner": maps.Clone(owner), "pending": pending,
		}
	}
	log.See(see(""))

	parent := answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.parent+"/trigger", `{"payload":{}}`),
		http.StatusCreated)
	a.call(t, parent.ID, domain.RunStateWaiting)

	// The parent's call uploaded the input and opened the invoke with its reference.
	var waitID, invoke, childID string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(),
		`SELECT id::text, invoke::text, child_run_id::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`,
		parent.ID).Scan(&waitID, &invoke, &childID))
	var target store.WorkflowInvokeTarget
	require.NoError(t, json.Unmarshal([]byte(invoke), &target))
	require.NotNil(t, target.InputRef, "the client sends a large input as a reference")
	assert.Nil(t, target.Input)
	sum := sha256.Sum256([]byte(a.invokeInput))
	assert.Equal(t, int64(len(a.invokeInput)), target.InputRef.Size)
	assert.Equal(t, hex.EncodeToString(sum[:]), target.InputRef.SHA256)
	id, err := store.BigValueID(a.project, target.InputRef.Key)
	require.NoError(t, err)
	valueID = id
	assert.Equal(t, 1, owns(parent.ID), "the opening makes the parent an owner")
	owner["1"], pending = "here", 1
	require.NoError(t, log.Do("OpenInvoke", func() (tracelog.State, error) { return see(parent.ID), nil }, 1))

	a.fireTimer(t, store.TimerWorkflowInvoke, waitID)
	child = childID
	var payload, rawRef *string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT payload::text, payload_ref::text FROM runs WHERE id = $1`, child).
		Scan(&payload, &rawRef))
	assert.Nil(t, payload, "the child keeps no inline copy")
	require.NotNil(t, rawRef)
	var ref domain.ValueRef
	require.NoError(t, json.Unmarshal([]byte(*rawRef), &ref))
	assert.Equal(t, *target.InputRef, ref, "the child has the reference the parent sent")
	assert.Equal(t, 1, owns(child), "the start makes the child an owner")
	owner["2"], pending = "here", 0
	require.NoError(t, log.Do("StartChild", func() (tracelog.State, error) { return see(parent.ID), nil }))

	a.call(t, child, domain.RunStateCompleted)
	require.Len(t, a.childInputs, 1)
	assert.Equal(t, a.invokeInput, a.childInputs[0], "the child's code gets the bytes the parent's code sent")
	log.See(see(parent.ID))

	a.fireTimer(t, store.TimerWorkflowChild, child)
	a.call(t, parent.ID, domain.RunStateCompleted)
	var result map[string]any
	var raw json.RawMessage
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT result FROM runs WHERE id = $1`, parent.ID).Scan(&raw))
	require.NoError(t, json.Unmarshal(raw, &result))
	assert.Equal(t, map[string]any{"size": float64(len(a.invokeInput)), "sha256": hex.EncodeToString(sum[:])}, result,
		"the parent ends with the child's output")
	assert.Len(t, a.childInputs, 1, "the child ran once")
	log.See(see(parent.ID))
	tracelog.Conform(t, &log, bigValueOpenInvoke)
}
