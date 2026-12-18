package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// hashStore is a mock store that also finds a run by the hash of its payload.
type hashStore struct {
	*APIStoreMock

	byHash func(sha string) *domain.JobRun
}

func (h *hashStore) GetRecentRunByPayloadHash(_ context.Context, _ store.ProjectScope, _, sha string, _ time.Duration) (*domain.JobRun, error) {
	return h.byHash(sha), nil
}

// withValues rebuilds the server of h with object storage.
func (h *runsTriggerHarness) withValues(t *testing.T, values RunValues, change func(*ServerDeps)) *runsTriggerHarness {
	t.Helper()
	deps := ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500},
		Store:  h.srv.store, Queue: h.srv.queue, Values: values,
	}
	if change != nil {
		change(&deps)
	}
	h.srv = NewServer(deps)
	closeOnCleanup(t, h.srv)
	return h
}

const largeTriggerPath = "/v1/jobs/018f3a5e-0000-7000-8000-000000000001/trigger"

func (h *runsTriggerHarness) triggerIn(body string, headers ...string) *httptest.ResponseRecorder {
	req := authedProjectRequest(http.MethodPost, largeTriggerPath, body, "proj-1")
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.srv.ServeHTTP(w, req)
	return w
}

func TestLargeTriggerPayloadBoundaries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		size, values int
		status       int
	}{
		{"RUNS-006 a payload of exactly 256 KB stays in the run", domain.InlineValueLimit, 0, http.StatusCreated},
		{"RUNS-006 one byte over 256 KB is stored apart", domain.InlineValueLimit + 1, 1, http.StatusCreated},
		{"RUNS-006 a payload of exactly 10 MB is stored apart", domain.MaxValueSize, 1, http.StatusCreated},
		{"RUNS-006 one byte over 10 MB is refused and makes no run", domain.MaxValueSize + 1, 0, http.StatusRequestEntityTooLarge},
		{"RUNS-006 a body over every limit is refused unread", domain.MaxValueSize + 4<<20, 0, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			values := &memoryValues{}
			h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, values, nil)
			payload := payloadOf(tc.size)

			w := h.triggerIn(`{"payload":` + payload + `}`)

			require.Equal(t, tc.status, w.Code, w.Body.String())
			assert.Equal(t, tc.values, values.count())
			if tc.status != http.StatusCreated {
				assert.Contains(t, w.Body.String(), "reason=payload_too_large")
				assert.Zero(t, h.enqueued.Load())
				return
			}
			require.EqualValues(t, 1, h.enqueued.Load())
			run := h.lastRun.Load()
			if tc.values == 0 {
				assert.Nil(t, run.PayloadRef)
				assert.Len(t, run.Payload, tc.size)
				return
			}
			require.NotNil(t, run.PayloadRef)
			assert.Empty(t, run.Payload)
			assert.EqualValues(t, tc.size, run.PayloadRef.Size)
			assert.Equal(t, store.RunValueOwner("proj-1", run.ID), values.owners[run.PayloadRef.Key])
			assert.Equal(t, payload, string(values.values[run.PayloadRef.Key]))
		})
	}

	t.Run("RUNS-006 a chunked body is held to the same limits", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{}
		h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, values, nil)
		for size, want := range map[int]int{
			100: http.StatusCreated, domain.InlineValueLimit + 1: http.StatusCreated, domain.MaxValueSize + 4<<20: http.StatusRequestEntityTooLarge,
		} {
			req := authedProjectRequest(http.MethodPost, largeTriggerPath, `{"payload":`+payloadOf(size)+`}`, "proj-1")
			req.ContentLength = -1
			w := httptest.NewRecorder()
			h.srv.ServeHTTP(w, req)
			assert.Equal(t, want, w.Code, "%d: %s", size, w.Body.String())
		}
		assert.Equal(t, 1, values.count())
	})

	t.Run("RUNS-006 without object storage the limits are as before", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{})
		w := h.triggerIn(`{"payload":` + payloadOf(domain.InlineValueLimit+1) + `}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Len(t, h.lastRun.Load().Payload, domain.InlineValueLimit+1)
		assert.Nil(t, h.lastRun.Load().PayloadRef)

		w = h.triggerIn(`{"payload":` + payloadOf(2<<20) + `}`)
		assert.GreaterOrEqual(t, w.Code, http.StatusBadRequest)
		assert.EqualValues(t, 1, h.enqueued.Load())
	})
}

func TestLargeTriggerStoresNothingForARefusal(t *testing.T) {
	t.Parallel()

	large := payloadOf(domain.InlineValueLimit + 1)
	for _, tc := range []struct {
		name    string
		opts    runsTriggerOptions
		body    string
		headers []string
		status  int
		answer  string
	}{
		{
			name: "RUNS-029 a repeat with the same key returns the first run",
			opts: runsTriggerOptions{existingKey: func(string) *domain.JobRun {
				return &domain.JobRun{ID: "run-first", Status: domain.RunStateRunning}
			}},
			headers: []string{"Idempotency-Key", "key-1"}, status: http.StatusOK, answer: "run-first",
		},
		{
			name:   "RUNS-006 a payload that breaks the schema",
			opts:   runsTriggerOptions{job: domain.Job{PayloadSchema: json.RawMessage(`{"type":"object","required":["order"]}`)}},
			status: http.StatusBadRequest, answer: "payload validation failed",
		},
		{name: "RUNS-006 a field out of its range", body: `{"priority":11,"payload":` + large + `}`, status: http.StatusUnprocessableEntity},
		{name: "RUNS-006 a body that is not JSON", body: `{"payload":` + large, status: http.StatusBadRequest, answer: "invalid request body"},
		{name: "RUNS-006 a dry run", body: `{"dry_run":true,"payload":` + large + `}`, status: http.StatusOK, answer: "payload_hash"},
		{
			name: "RUNS-006 a debounced job keeps the limit of every request",
			opts: runsTriggerOptions{job: domain.Job{DebounceWindowSecs: 30}},
			body: `{"payload":` + payloadOf(2<<20) + `}`, status: http.StatusRequestEntityTooLarge,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			values := &memoryValues{}
			h := newRunsTriggerHarness(t, tc.opts).withValues(t, values, nil)
			body := tc.body
			if body == "" {
				body = `{"payload":` + large + `}`
			}

			w := h.triggerIn(body, tc.headers...)

			require.Equal(t, tc.status, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), tc.answer)
			assert.Zero(t, h.enqueued.Load())
			assert.Zero(t, values.count())
		})
	}

	t.Run("RUNS-041 a debounced job keeps a large payload in its window", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{}
		h := newRunsTriggerHarness(t, runsTriggerOptions{job: domain.Job{DebounceWindowSecs: 30}}).withValues(t, values, nil)

		w := h.triggerIn(`{"debounce_key":"d","payload":` + large + `}`)

		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotNil(t, h.debounced.Load())
		assert.Equal(t, large, string(h.debounced.Load().Payload))
		assert.Zero(t, values.count())
	})

	t.Run("RUNS-040 the same large payload inside the dedup window returns the earlier run", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{}
		h := newRunsTriggerHarness(t, runsTriggerOptions{job: domain.Job{DedupWindowSecs: 300}})
		sum := sha256.Sum256([]byte(large))
		hashes := &hashStore{APIStoreMock: mustBe[*APIStoreMock](t, h.srv.store), byHash: func(sha string) *domain.JobRun {
			if sha != hex.EncodeToString(sum[:]) {
				return nil
			}
			return &domain.JobRun{ID: "run-earlier", Status: domain.RunStateQueued}
		}}
		h.withValues(t, values, func(deps *ServerDeps) { deps.Store = hashes })

		w := h.triggerIn(`{"payload":` + large + `}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "run-earlier")
		assert.Zero(t, values.count())

		w = h.triggerIn(`{"payload":` + payloadOf(domain.InlineValueLimit+2) + `}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Equal(t, 1, values.count(), "another payload is another run")
	})

	t.Run("RUNS-006 object storage that is down answers an error to retry", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{err: &store.BigValueUnavailableError{Err: errors.New("connection refused")}}
		h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, values, nil)

		w := h.triggerIn(`{"payload":` + large + `}`)
		assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		assert.Equal(t, "5", w.Header().Get("Retry-After"))
		assert.NotContains(t, w.Body.String(), "refused")
		assert.Zero(t, h.enqueued.Load())

		w = h.triggerIn(`{"payload":{"n":1}}`)
		assert.Equal(t, http.StatusCreated, w.Code, "a small payload needs no storage")
	})

	t.Run("RUNS-006 a caller without credentials sends no large body", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{}
		h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, values, nil)
		unread := strings.NewReader(`{"payload":` + large + `}`)
		size := unread.Len()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, largeTriggerPath, unread)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.srv.ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Equal(t, size, unread.Len(), "the body was not read")
		assert.Zero(t, values.count())
	})
}

func TestLargeTriggerSlots(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-006 a project may not take the slots of the others", func(t *testing.T) {
		t.Parallel()
		var slots largeTriggerSlots
		releases := make([]func(), 0, maxProjectLargeTriggers)
		for range maxProjectLargeTriggers {
			release, ok := slots.take("a")
			require.True(t, ok)
			releases = append(releases, release)
		}
		_, ok := slots.take("a")
		assert.False(t, ok)
		release, ok := slots.take("b")
		require.True(t, ok)
		release()
		releases[0]()
		_, ok = slots.take("a")
		assert.True(t, ok)
	})

	t.Run("RUNS-006 a trigger beyond the slots is asked to come back", func(t *testing.T) {
		t.Parallel()
		values := &memoryValues{}
		h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, values, nil)
		for range maxProjectLargeTriggers {
			_, ok := h.srv.largeTriggers.take("proj-1")
			require.True(t, ok)
		}
		w := h.triggerIn(`{"payload":` + payloadOf(domain.InlineValueLimit+1) + `}`)
		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Zero(t, values.count())
		w = h.triggerIn(`{"payload":{"n":1}}`)
		assert.Equal(t, http.StatusCreated, w.Code, "a small trigger needs no slot")
	})
}

func TestLargeTriggerSlotIsGivenBack(t *testing.T) {
	t.Parallel()
	h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, &memoryValues{}, nil)
	for range maxProjectLargeTriggers + 1 {
		w := h.triggerIn(`{"payload":` + payloadOf(domain.InlineValueLimit+1) + `}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	}
	assert.Zero(t, h.srv.largeTriggers.total)
	assert.Empty(t, h.srv.largeTriggers.projects)
}

// A stored payload gives way to the state of the checkpoint: a run holds one payload.
func TestReplayFromCheckpointDropsTheStoredPayload_RUNS006(t *testing.T) {
	t.Parallel()
	h := newRunsTriggerHarness(t, runsTriggerOptions{})
	ms := mustBe[*APIStoreMock](t, h.srv.store)
	ms.GetRunFunc = func(_ context.Context, id string) (*domain.JobRun, error) {
		return &domain.JobRun{
			ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateCompleted,
			PayloadRef: &domain.ValueRef{Key: "values/1", Size: 300000, SHA256: strings.Repeat("a", 64)},
		}, nil
	}
	ms.ListRunCheckpointsFunc = func(context.Context, string, int, *domain.PageCursor) ([]domain.RunCheckpoint, error) {
		return []domain.RunCheckpoint{{Sequence: 2, State: json.RawMessage(`{"at":2}`)}}, nil
	}

	w := httptest.NewRecorder()
	h.srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/runs/run-1/replay?from_checkpoint=2", "", "proj-1"))

	require.Less(t, w.Code, http.StatusBadRequest, w.Body.String())
	assert.JSONEq(t, `{"at":2}`, string(h.lastRun.Load().Payload))
	assert.Nil(t, h.lastRun.Load().PayloadRef)
}

// Every trigger takes one request of the rate limit of its route, whichever way its payload goes, and a
// caller that may not trigger takes none.
func TestLargeTriggerCountsOnceAgainstTheRateLimit_RUNS006(t *testing.T) {
	t.Parallel()
	h := newRunsTriggerHarness(t, runsTriggerOptions{}).withValues(t, &memoryValues{}, nil)
	var early, late, served int
	counting := func(count *int) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				*count++
				next.ServeHTTP(w, r)
			})
		}
	}
	end := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served++ })
	chain := h.srv.storeLargePayloads(counting(&early), counting(&early))(unlessCounted(counting(&late))(end))
	send := func(path, body string, scopes ...string) {
		ctx := context.WithValue(t.Context(), ctxProjectIDKey, "proj-1")
		if len(scopes) > 0 {
			ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
			ctx = context.WithValue(ctx, ctxScopesKey, scopes)
		} else {
			ctx = context.WithValue(ctx, ctxInternalCallerKey, true)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		chain.ServeHTTP(httptest.NewRecorder(), req)
	}
	large := payloadOf(domain.InlineValueLimit + 1)

	send(largeTriggerPath, `{"payload":{"n":1}}`, domain.ScopeJobsTrigger)
	assert.Equal(t, []int{0, 1, 1}, []int{early, late, served}, "small")
	send(largeTriggerPath, `{"payload":`+large+`}`, domain.ScopeJobsTrigger)
	assert.Equal(t, []int{1, 1, 2}, []int{early, late, served}, "large")
	send(largeTriggerPath+"/bulk", `{"items":[{"payload":`+large+`}]}`, domain.ScopeJobsTrigger)
	assert.Equal(t, []int{2, 1, 3}, []int{early, late, served}, "bulk")
	send(largeTriggerPath, `{"payload":`+large+`}`, domain.ScopeJobsRead)
	assert.Equal(t, []int{2, 2, 4}, []int{early, late, served}, "a key that may not trigger goes on to be refused")
}
