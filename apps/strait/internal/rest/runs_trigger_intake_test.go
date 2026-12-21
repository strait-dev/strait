//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// runsTriggerHarness drives POST /v2/jobs/job-1/trigger against a mock store and
// queue and records which store paths the trigger touched.
type runsTriggerHarness struct {
	srv       *Server
	enqueued  atomic.Int32
	lastRun   atomic.Pointer[domain.JobRun]
	debounced atomic.Pointer[domain.DebouncePending]
}

type runsTriggerOptions struct {
	job          domain.Job
	existingKey  func(key string) *domain.JobRun
	recentByHash func(window time.Duration, payload json.RawMessage) *domain.JobRun
	maxBodyBytes int64
}

//nolint:gocritic // Each test writes its options as a literal.
func newRunsTriggerHarness(t *testing.T, opts runsTriggerOptions) *runsTriggerHarness {
	t.Helper()
	h := &runsTriggerHarness{}
	job := opts.job
	if job.ID == "" {
		job.ID = "job-1"
	}
	job.ProjectID = "proj-1"
	job.Enabled = true
	if job.TimeoutSecs == 0 {
		job.TimeoutSecs = 60
	}
	ms := &APIStoreMock{
		GetJobFunc: func(context.Context, string) (*domain.Job, error) {
			j := job
			return &j, nil
		},
		GetRunByIdempotencyKeyFunc: func(_ context.Context, _, key string) (*domain.JobRun, error) {
			if opts.existingKey == nil {
				return nil, nil
			}
			return opts.existingKey(key), nil
		},
		FindRecentRunByPayloadFunc: func(_ context.Context, _ string, payload json.RawMessage, window time.Duration) (*domain.JobRun, error) {
			if opts.recentByHash == nil {
				return nil, nil
			}
			return opts.recentByHash(window, payload), nil
		},
		GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) { return nil, nil },
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) {
			return true, nil
		},
		UpsertDebouncePendingFunc: func(_ context.Context, pending *domain.DebouncePending) error {
			pending.FireAt = time.Now().Add(pending.Window) // as the store does
			clone := *pending
			h.debounced.Store(&clone)
			return nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		h.enqueued.Add(1)
		clone := *run
		h.lastRun.Store(&clone)
		return nil
	}}
	if opts.maxBodyBytes > 0 {
		h.srv = NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret:      "test-secret-value",
				JWTSigningKey:       testJWTSigningKey,
				MaxBulkTriggerItems: 500,
				MaxRequestBodySize:  opts.maxBodyBytes,
				// A body of megabytes takes under a second to decode, but under -race on a busy
				// runner it took longer than the default 30s and the request ended as a 504.
				// These tests are about the size limits, not the deadline of a request.
				RequestTimeout: 10 * time.Minute,
			},
			Store: ms,
			Queue: mq,
		})
		t.Cleanup(h.srv.Close)
		return h
	}
	h.srv = newTestServer(t, ms, mq, nil)
	return h
}

func (h *runsTriggerHarness) trigger(body string, headers ...string) *httptest.ResponseRecorder {
	req := authedRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.srv.ServeHTTP(w, req)
	return w
}

func TestRunsTriggerPayloadSizeBoundary(t *testing.T) {
	t.Parallel()

	payloadOfSize := func(size int) string {
		const frame = `{"blob":""}`
		return `{"blob":"` + strings.Repeat("a", size-len(frame)) + `"}`
	}

	t.Run("RUNS-006 a payload exactly at the size limit is accepted", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{maxBodyBytes: 8 << 20})
		raw := payloadOfSize(maxPayloadSize)
		require.Len(t, raw, maxPayloadSize)

		w := h.trigger(`{"payload":` + raw + `}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.EqualValues(t, 1, h.enqueued.Load())
	})

	t.Run("RUNS-006 a payload one byte over the size limit is rejected and stores no run", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{maxBodyBytes: 8 << 20})
		raw := payloadOfSize(maxPayloadSize + 1)

		w := h.trigger(`{"payload":` + raw + `}`)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "payload")
		assert.EqualValues(t, 0, h.enqueued.Load())
	})
}

func TestRunsTriggerHostilePayloads(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-007 more than one JSON value is rejected and never canonicalized", func(t *testing.T) {
		t.Parallel()
		_, _, err := canonicalizePayload(json.RawMessage(`{"a":1}{"b":2}`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "single JSON value")
	})

	t.Run("RUNS-007 truncated and invalid JSON is rejected", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{`{"a":`, `{"a":1,}`, `[1,2`, `nope`, `{"a":"\x"}`} {
			_, _, err := canonicalizePayload(json.RawMessage(raw))
			assert.Error(t, err, "payload %q must be rejected", raw)
		}
	})

	t.Run("RUNS-007 an escaped null byte stays escaped and the canonical form is stable", func(t *testing.T) {
		t.Parallel()
		raw := json.RawMessage(`{"z":1,"k":"a\u0000b"}`)
		first, firstHash, err := canonicalizePayload(raw)
		require.NoError(t, err)
		second, secondHash, err := canonicalizePayload(raw)
		require.NoError(t, err)

		assert.Equal(t, string(first), string(second))
		assert.Equal(t, firstHash, secondHash)
		assert.NotContains(t, string(first), "\x00", "the stored form carries no raw null byte")
		assert.Contains(t, string(first), `\u0000`)

		reordered, reorderedHash, err := canonicalizePayload(json.RawMessage(`{"k":"a\u0000b","z":1}`))
		require.NoError(t, err)
		assert.Equal(t, string(first), string(reordered))
		assert.Equal(t, firstHash, reorderedHash, "key order does not change the canonical form")
	})

	t.Run("RUNS-007 a raw null byte in the request body never reaches the stored run", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{})

		w := h.trigger("{\"payload\":{\"key\":\"val\x00ue\"}}")
		require.NotEqual(t, http.StatusInternalServerError, w.Code, w.Body.String())
		if run := h.lastRun.Load(); run != nil {
			assert.NotContains(t, string(run.Payload), "\x00")
		}
	})
}

func TestRunsTriggerIdempotencyAndDedupOrder(t *testing.T) {
	t.Parallel()

	first := &domain.JobRun{ID: "run-first", Status: domain.RunStateRunning, Payload: json.RawMessage(`{"n":1}`)}

	t.Run("RUNS-029 a repeated key with a different payload returns the first run and makes no second run", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			existingKey: func(key string) *domain.JobRun {
				require.Equal(t, "key-1", key)
				return first
			},
		})

		w := h.trigger(`{"payload":{"n":2}}`, "Idempotency-Key", "key-1")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var body map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		assert.Equal(t, "run-first", body["id"])
		assert.Equal(t, true, body["idempotency_hit"])
		assert.EqualValues(t, 0, h.enqueued.Load(), "the second payload starts no run")
		assert.JSONEq(t, `{"n":1}`, string(first.Payload), "the first run keeps its own payload")
	})

	t.Run("RUNS-040 a new key with a payload inside the dedup window returns the earlier run", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			job:         domain.Job{DedupWindowSecs: 300},
			existingKey: func(string) *domain.JobRun { return nil },
			recentByHash: func(time.Duration, json.RawMessage) *domain.JobRun {
				return &domain.JobRun{ID: "run-earlier", Status: domain.RunStateQueued}
			},
		})

		w := h.trigger(`{"payload":{"n":1}}`, "Idempotency-Key", "brand-new-key")
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "run-earlier")
		assert.EqualValues(t, 0, h.enqueued.Load(), "dedup wins even though the key is new")
	})

	t.Run("RUNS-050 a key hit is decided before dedup and debounce", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			job:         domain.Job{DedupWindowSecs: 300, DebounceWindowSecs: 30},
			existingKey: func(string) *domain.JobRun { return first },
			recentByHash: func(time.Duration, json.RawMessage) *domain.JobRun {
				require.Fail(t, "dedup must not run after a key hit")
				return nil
			},
		})

		w := h.trigger(`{"payload":{"n":1}}`, "Idempotency-Key", "key-1")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "run-first")
		assert.Nil(t, h.debounced.Load(), "a key hit writes no pending debounce row")
	})

	t.Run("RUNS-050 a dedup hit is decided before debounce", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			job:         domain.Job{DedupWindowSecs: 300, DebounceWindowSecs: 30},
			existingKey: func(string) *domain.JobRun { return nil },
			recentByHash: func(time.Duration, json.RawMessage) *domain.JobRun {
				return &domain.JobRun{ID: "run-earlier", Status: domain.RunStateQueued}
			},
		})

		w := h.trigger(`{"payload":{"n":1}}`, "Idempotency-Key", "key-2")
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "run-earlier")
		assert.Nil(t, h.debounced.Load(), "a dedup hit writes no pending debounce row")
	})

	t.Run("RUNS-050 with no key hit and no dedup hit the trigger is debounced", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{
			job:         domain.Job{DedupWindowSecs: 300, DebounceWindowSecs: 30},
			existingKey: func(string) *domain.JobRun { return nil },
		})

		w := h.trigger(`{"payload":{"n":1},"debounce_key":"d"}`, "Idempotency-Key", "key-3")
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotNil(t, h.debounced.Load())
		assert.EqualValues(t, 0, h.enqueued.Load())
	})
}

func TestRunsTriggerDedupWindowEdge(t *testing.T) {
	t.Parallel()

	const window = 300
	// The earlier run was created `age` before the trigger. The mock store answers
	// the way the SQL does: a run is a duplicate only when it is newer than the
	// cutoff of the window the handler passes. It compares the fixed age, not the
	// wall clock, so a slow machine cannot move a run across the edge.
	cases := []struct {
		name     string
		age      time.Duration
		wantRuns int32
		wantBody string
	}{
		{"RUNS-037 an identical payload one second inside the window is a duplicate", (window - 1) * time.Second, 0, "run-earlier"},
		{"RUNS-037 an identical payload one second outside the window makes a new run", (window + 1) * time.Second, 1, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			earlier := &domain.JobRun{ID: "run-earlier", Status: domain.RunStateQueued, CreatedAt: time.Now().Add(-tc.age)}
			h := newRunsTriggerHarness(t, runsTriggerOptions{
				job: domain.Job{DedupWindowSecs: window},
				recentByHash: func(window time.Duration, _ json.RawMessage) *domain.JobRun {
					if tc.age > window {
						return nil
					}
					return earlier
				},
			})

			w := h.trigger(`{"payload":{"n":1}}`)
			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			assert.Equal(t, tc.wantRuns, h.enqueued.Load())
			if tc.wantBody != "" {
				assert.Contains(t, w.Body.String(), tc.wantBody)
			}
		})
	}
}

func TestRunsTriggerDebounceFirstTrigger(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-041 the first trigger in a window writes a pending row and returns its fire time, with no run", func(t *testing.T) {
		t.Parallel()
		h := newRunsTriggerHarness(t, runsTriggerOptions{job: domain.Job{DebounceWindowSecs: 30}})

		before := time.Now()
		w := h.trigger(`{"payload":{"n":1},"debounce_key":"customer-7"}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())

		pending := h.debounced.Load()
		require.NotNil(t, pending)
		assert.Equal(t, "customer-7", pending.DebounceKey)
		assert.Equal(t, "job-1", pending.JobID)
		assert.WithinDuration(t, before.Add(30*time.Second), pending.FireAt, 2*time.Second)
		assert.EqualValues(t, 0, h.enqueued.Load(), "no run exists before the window passes")

		var body map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		assert.Equal(t, true, body["debounced"])
		fireAt, err := time.Parse(time.RFC3339Nano, mustBe[string](t, body["fire_at"]))
		require.NoError(t, err)
		assert.WithinDuration(t, pending.FireAt, fireAt, time.Second, "the caller learns the stored fire time")
	})
}
