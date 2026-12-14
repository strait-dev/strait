//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/api"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// valueEnv is a chainingEnv with an API server, and an endpoint whose code uses it with its run token.
type valueEnv struct {
	chainingEnv

	api *httptest.Server
	// large is a JSON document over the inline limit.
	large []byte
}

func newValueEnv(t *testing.T) *valueEnv {
	t.Helper()
	env := &valueEnv{
		chainingEnv: newChainingEnv(t),
		large:       []byte(`{"order":"42","rows":"` + strings.Repeat("x", domain.InlineValueLimit) + `"}`),
	}
	env.api = env.server(t, env.deps.values.api)
	return env
}

func (e *valueEnv) server(t *testing.T, values api.RunValues) *httptest.Server {
	t.Helper()
	srv := api.NewServer(api.ServerDeps{
		Config: e.deps.config, Store: e.queries, Queue: e.queue, TxPool: e.deps.db, Values: values,
	})
	listener := httptest.NewServer(srv)
	t.Cleanup(func() {
		listener.Close()
		srv.Close()
	})
	return listener
}

// endpoint serves customer code that answers with what handle returns.
func (e *valueEnv) endpoint(t *testing.T, handle func(call *valueCall) (contentType string, body []byte)) func(*domain.Job) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		contentType, answer := handle(&valueCall{
			T: t, api: e.api.URL, runID: r.Header.Get("X-Run-Id"), token: r.Header.Get(dispatch.HeaderRunToken),
			contentType: r.Header.Get("Content-Type"), body: body,
		})
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(answer)
	}))
	t.Cleanup(server.Close)
	return func(j *domain.Job) { j.EndpointURL = server.URL }
}

// valueCall is one call of customer code.
type valueCall struct {
	*testing.T

	api, runID, token, contentType string
	body                           []byte
}

func (c *valueCall) request(method, route string, header map[string]string, body []byte) (int, []byte) {
	c.Helper()
	req, err := http.NewRequestWithContext(c.Context(), method, c.api+"/sdk/v1/runs/"+c.runID+route, bytes.NewReader(body))
	if !assert.NoError(c, err) {
		return 0, nil
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	for key, value := range header {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if !assert.NoError(c, err) {
		return 0, nil
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	assert.NoError(c, err)
	return resp.StatusCode, answer
}

// upload stores value and returns its reference as the document it is sent as.
func (c *valueCall) upload(value []byte) []byte {
	c.Helper()
	sum := sha256.Sum256(value)
	status, answer := c.request(http.MethodPost, "/values", map[string]string{"Strait-Value-Sha256": hex.EncodeToString(sum[:])}, value)
	assert.Equal(c, http.StatusCreated, status, string(answer))
	return answer
}

func (c *valueCall) read(ref domain.ValueRef) (int, []byte) {
	c.Helper()
	return c.request(http.MethodGet, "/values/"+path.Base(ref.Key), nil, nil)
}

func refOf(t *testing.T, document []byte) domain.ValueRef {
	t.Helper()
	ref, err := domain.ParseValueRef(document)
	assert.NoError(t, err)
	return ref
}

// chainedRun waits for the run that source chained to, and for its end.
func (e *valueEnv) chainedRun(t *testing.T, sourceRunID string) *domain.JobRun {
	t.Helper()
	var id string
	require.Eventually(t, func() bool {
		return chainingDB.Pool.QueryRow(context.Background(), `SELECT id::text FROM runs WHERE parent_run_id = $1`, sourceRunID).Scan(&id) == nil
	}, 15*time.Second, 50*time.Millisecond, "no run was chained")
	return e.waitFinished(t, id)
}

// deleteRuns deletes the finished runs of a job as retention does, and lets every due value be swept.
func (e *valueEnv) deleteRuns(t *testing.T, job *domain.Job) {
	t.Helper()
	ctx := context.Background()
	_, err := chainingDB.Pool.Exec(ctx, `UPDATE big_values SET upload_ends_at = now() - interval '1 second'`)
	require.NoError(t, err)
	_, err = chainingDB.Pool.Exec(ctx, `
		UPDATE runs SET created_at = created_at - interval '40 days', started_at = started_at - interval '40 days',
			finished_at = finished_at - interval '40 days'
		WHERE definition_id = $1`, job.ID)
	require.NoError(t, err)
	cutoff := time.Now().Add(-30 * 24 * time.Hour)
	deleted, err := e.queries.DeleteRetainedRuns(ctx, testutil.AccessProjectScope(e.project),
		store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 100)
	require.NoError(t, err)
	require.Positive(t, deleted)
	_, err = e.deps.values.background.Sweep(ctx, 100)
	require.NoError(t, err)
}

func TestBigValuesOfJobRuns(t *testing.T) {
	const refType = dispatch.ValueRefContentType
	env := newValueEnv(t)
	ctx := context.Background()

	t.Run("RUNS-006 WFL-048 a result by reference reaches the chained run and outlives its source", func(t *testing.T) {
		var got struct {
			sync.Mutex
			contentType      string
			read, payload    []byte
			readStatus, code int
		}
		next := env.job(t, "value-next", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			got.Lock()
			defer got.Unlock()
			got.contentType = c.contentType
			got.readStatus, got.read = c.read(refOf(t, c.body))
			got.code, got.payload = c.request(http.MethodGet, "/payload", nil, nil)
			return "application/json", []byte(`{"ok":true}`)
		}))
		answer := env.endpoint(t, func(c *valueCall) (string, []byte) { return refType, c.upload(env.large) })
		source := env.job(t, "value-source", "", func(j *domain.Job) {
			answer(j)
			j.OnCompleteTriggerJob = next.Slug
			j.ResultSchema = json.RawMessage(`{"type":"object","required":["order"]}`)
		})

		run := env.waitFinished(t, env.trigger(t, source).ID)

		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		require.NotNil(t, run.ResultRef)
		assert.Equal(t, int64(len(env.large)), run.ResultRef.Size)
		assert.Empty(t, run.Result)
		chained := env.chainedRun(t, run.ID)
		require.Equal(t, domain.RunStateCompleted, chained.Status, chained.Error)
		assert.Equal(t, run.ResultRef, chained.PayloadRef)
		got.Lock()
		defer got.Unlock()
		assert.Equal(t, refType, got.contentType)
		assert.Equal(t, http.StatusOK, got.readStatus)
		assert.True(t, bytes.Equal(env.large, got.read), "the chained run reads the bytes the source stored")
		assert.Equal(t, http.StatusOK, got.code)
		assert.JSONEq(t, string(env.large), string(got.payload))

		env.deleteRuns(t, source)
		_, kept := env.s3.Object("values", run.ResultRef.Key)
		assert.True(t, kept, "the chained run still has the value")
		env.deleteRuns(t, next)
		_, kept = env.s3.Object("values", run.ResultRef.Key)
		assert.False(t, kept, "the last owner is gone")
		assert.Zero(t, env.count(t, `SELECT count(*) FROM big_values`))
	})

	t.Run("WFL-057 a spawned child has a copy of its parent's value", func(t *testing.T) {
		child := env.job(t, "value-child", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			status, value := c.read(refOf(t, c.body))
			assert.Equal(t, http.StatusOK, status)
			assert.True(t, bytes.Equal(env.large, value))
			return "application/json", []byte(`1`)
		}))
		parent := env.job(t, "value-parent", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			ref := refOf(t, c.upload(env.large))
			body, err := json.Marshal(map[string]any{"job_slug": child.Slug, "project_id": env.project, "payload_ref": ref})
			assert.NoError(t, err)
			status, answer := c.request(http.MethodPost, "/spawn", map[string]string{"Content-Type": "application/json"}, body)
			assert.Equal(t, http.StatusCreated, status, string(answer))
			return "application/json", []byte(`1`)
		}))

		run := env.waitFinished(t, env.trigger(t, parent).ID)

		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		spawned := env.chainedRun(t, run.ID)
		require.Equal(t, domain.RunStateCompleted, spawned.Status, spawned.Error)
		require.NotNil(t, spawned.PayloadRef)
		assert.Zero(t, env.count(t, `SELECT count(*) FROM big_values WHERE run_id = $1 AND id::text = $2`, run.ID, path.Base(spawned.PayloadRef.Key)))
		env.deleteRuns(t, parent)
		_, kept := env.s3.Object("values", spawned.PayloadRef.Key)
		assert.True(t, kept)
	})

	t.Run("WFL-056 a run can neither read nor end with a value of another run or project", func(t *testing.T) {
		var other domain.ValueRef
		owner := env.job(t, "value-owner", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			ref := c.upload(env.large)
			other = refOf(t, ref)
			return refType, ref
		}))
		require.Equal(t, domain.RunStateCompleted, env.waitFinished(t, env.trigger(t, owner).ID).Status)
		foreign, err := env.deps.values.api.Save(ctx, store.RunValueOwner(uuid.NewString(), uuid.NewString()), env.large)
		require.NoError(t, err)

		for name, ref := range map[string]domain.ValueRef{"another-run": other, "another-project": foreign} {
			thief := env.job(t, "value-"+name, "", env.endpoint(t, func(c *valueCall) (string, []byte) {
				status, answer := c.read(ref)
				assert.Equal(t, http.StatusNotFound, status, string(answer))
				body, err := json.Marshal(map[string]any{"result_ref": ref})
				assert.NoError(t, err)
				status, answer = c.request(http.MethodPost, "/complete", map[string]string{"Content-Type": "application/json"}, body)
				assert.Equal(t, http.StatusNotFound, status, string(answer))
				document, err := json.Marshal(ref)
				assert.NoError(t, err)
				return refType, document
			}))
			run := env.waitFinished(t, env.trigger(t, thief).ID)
			assert.True(t, run.Status.IsFailure(), "%s: %s", name, run.Status)
			assert.Contains(t, run.Error, "cannot be used", name)
			assert.Nil(t, run.ResultRef, name)
		}
	})

	t.Run("WFL-056 a link to a value dies with the run", func(t *testing.T) {
		var call valueCall
		var ref domain.ValueRef
		job := env.job(t, "value-after", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			document := c.upload(env.large)
			call, ref = *c, refOf(t, document)
			return refType, document
		}))
		require.Equal(t, domain.RunStateCompleted, env.waitFinished(t, env.trigger(t, job).ID).Status)

		status, _ := call.read(ref)
		assert.Equal(t, http.StatusGone, status)
	})

	t.Run("WFL-052 an upload that is not what it says is refused", func(t *testing.T) {
		job := env.job(t, "value-wrong", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			sum := sha256.Sum256([]byte("something else"))
			for _, tc := range []struct {
				hash string
				body []byte
				want int
			}{
				{hash: hex.EncodeToString(sum[:]), body: env.large, want: http.StatusUnprocessableEntity},
				{hash: "", body: env.large, want: http.StatusBadRequest},
				{hash: hex.EncodeToString(sum[:]), body: make([]byte, domain.MaxValueSize+1), want: http.StatusRequestEntityTooLarge},
			} {
				status, answer := c.request(http.MethodPost, "/values", map[string]string{"Strait-Value-Sha256": tc.hash}, tc.body)
				assert.Equal(t, tc.want, status, string(answer))
			}
			return "application/json", []byte(`1`)
		}))
		require.Equal(t, domain.RunStateCompleted, env.waitFinished(t, env.trigger(t, job).ID).Status)
	})

	t.Run("WFL-048 a mapped payload that is still large is a value of the chained run", func(t *testing.T) {
		next := env.job(t, "value-mapped", "/ok", nil)
		answer := env.endpoint(t, func(c *valueCall) (string, []byte) { return refType, c.upload(env.large) })
		source := env.job(t, "value-to-mapped", "", func(j *domain.Job) {
			answer(j)
			j.OnCompleteTriggerJob = next.Slug
			j.OnCompletePayloadMapping = json.RawMessage(`{"all":"rows"}`)
		})

		run := env.waitFinished(t, env.trigger(t, source).ID)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		chained := env.chainedRun(t, run.ID)

		require.NotNil(t, chained.PayloadRef, "%s", chained.Payload[:min(len(chained.Payload), 200)])
		assert.NotEqual(t, run.ResultRef.Key, chained.PayloadRef.Key)
		data, err := env.deps.values.api.Load(ctx, store.RunValueOwner(env.project, chained.ID), *chained.PayloadRef)
		require.NoError(t, err)
		var mapped struct{ All string }
		require.NoError(t, json.Unmarshal(data, &mapped))
		assert.Len(t, mapped.All, domain.InlineValueLimit)
	})
}

func TestLargeInlineValuesOfJobRuns(t *testing.T) {
	env := newValueEnv(t)
	ctx := context.Background()
	stored := func(t *testing.T, run *domain.JobRun, ref *domain.ValueRef) {
		t.Helper()
		if !assert.NotNil(t, ref) {
			return
		}
		data, err := env.deps.values.api.Load(ctx, store.RunValueOwner(env.project, run.ID), *ref)
		require.NoError(t, err)
		assert.JSONEq(t, string(env.large), string(data))
	}

	t.Run("PROTO-020 a large answer of an endpoint is stored apart from the run", func(t *testing.T) {
		job := env.job(t, "inline-answer", "", env.endpoint(t, func(*valueCall) (string, []byte) { return "application/json", env.large }))
		run := env.waitFinished(t, env.trigger(t, job).ID)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		assert.Empty(t, run.Result)
		stored(t, run, run.ResultRef)
		env.deleteRuns(t, job)
		assert.Empty(t, env.s3.Names(), "the value goes with its run")
	})

	t.Run("PROTO-020 a large result of an SDK complete is stored apart from the run", func(t *testing.T) {
		job := env.job(t, "inline-complete", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			status, answer := c.request(http.MethodPost, "/complete", map[string]string{"Content-Type": "application/json"},
				[]byte(`{"result":`+string(env.large)+`}`))
			assert.Equal(t, http.StatusOK, status, string(answer))
			return "application/json", []byte(`1`)
		}))
		run := env.waitFinished(t, env.trigger(t, job).ID)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		assert.Empty(t, run.Result)
		stored(t, run, run.ResultRef)
	})

	t.Run("RUNS-006 a large payload of a spawn is stored apart from the child", func(t *testing.T) {
		child := env.job(t, "inline-child", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			status, value := c.read(refOf(t, c.body))
			assert.Equal(t, http.StatusOK, status)
			assert.JSONEq(t, string(env.large), string(value))
			return "application/json", []byte(`1`)
		}))
		parent := env.job(t, "inline-parent", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
			status, answer := c.request(http.MethodPost, "/spawn", map[string]string{"Content-Type": "application/json"},
				[]byte(`{"job_slug":"`+child.Slug+`","project_id":"`+env.project+`","payload":`+string(env.large)+`}`))
			assert.Equal(t, http.StatusCreated, status, string(answer))
			return "application/json", []byte(`1`)
		}))
		run := env.waitFinished(t, env.trigger(t, parent).ID)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		spawned := env.chainedRun(t, run.ID)
		require.Equal(t, domain.RunStateCompleted, spawned.Status, spawned.Error)
		assert.Empty(t, spawned.Payload)
		stored(t, spawned, spawned.PayloadRef)
	})

	t.Run("PROTO-020 a large answer stays in the run while storage is down", func(t *testing.T) {
		job := env.job(t, "inline-down", "", env.endpoint(t, func(*valueCall) (string, []byte) { return "application/json", env.large }))
		env.s3.Fail(errors.New("storage is down"))
		run := env.waitFinished(t, env.trigger(t, job).ID)
		env.s3.Fail(nil)
		require.Equal(t, domain.RunStateCompleted, run.Status, run.Error)
		assert.Nil(t, run.ResultRef)
		assert.JSONEq(t, string(env.large), string(run.Result))
	})
}

func TestBigValuesWithoutObjectStorage(t *testing.T) {
	env := newValueEnv(t)
	env.api = env.server(t, nil)
	env.deps.values = bigValues{}
	job := env.job(t, "no-storage", "", env.endpoint(t, func(c *valueCall) (string, []byte) {
		sum := sha256.Sum256(env.large)
		status, answer := c.request(http.MethodPost, "/values", map[string]string{"Strait-Value-Sha256": hex.EncodeToString(sum[:])}, env.large)
		assert.Equal(t, http.StatusNotImplemented, status)
		assert.Contains(t, string(answer), "no object storage")
		return "application/json", []byte(`1`)
	}))
	assert.Equal(t, domain.RunStateCompleted, env.waitFinished(t, env.trigger(t, job).ID).Status, "a run without a value is as before")
}
