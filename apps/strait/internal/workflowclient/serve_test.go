package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
)

// serveFixture is serve() for one workflow "flow" of code version v1, with a fake Strait behind it.
type serveFixture struct {
	handler *Handler
	runs    atomic.Int32
	keys    sync.Map // step keys that customer code saw, to the number of side effects done for each
	now     time.Time
}

func newServeFixture(t *testing.T, now time.Time, secrets ...string) *serveFixture {
	t.Helper()
	f := &serveFixture{now: now}
	api := httptest.NewServer(newFakeStrait(straitScript{}, flowRunToken, nil))
	t.Cleanup(api.Close)
	if secrets == nil {
		secrets = []string{flowSecret}
	}
	f.handler = NewHandler(Options{
		Secrets: secrets, API: api.URL, HTTPClient: api.Client(), CodeVersion: "v1",
		Now: func() time.Time { return f.now },
		Workflows: map[string]Workflow{"flow": func(c *Context, input jsontext.Value) (any, error) {
			f.runs.Add(1)
			return c.Run("charge", func(_ context.Context, step StepInfo) (any, error) {
				// Customer code that honors the key does its side effect once for each key.
				count, _ := f.keys.LoadOrStore(step.Key, new(atomic.Int32))
				count.(*atomic.Int32).Add(1)
				return input, nil
			})
		}},
	})
	return f
}

func callBody(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	call := map[string]any{
		"protocol": "1.0", "run_id": "run_serve", "workflow": "flow", "code_version": "v1", "claim": 1, "attempt": 1,
		"idempotency_key": "ik_serve", "budget_ms": 20000, "timeout_ms": 60000, "journal": []any{}, "steps": 0,
		"input": map[string]any{"order": "ord_1"}, "limits": map[string]any{"inline_bytes": 32768, "steps": 1000, "branches": 200},
	}
	for name, value := range fields {
		if value == nil {
			delete(call, name)
			continue
		}
		call[name] = value
	}
	body, err := encode(call)
	require.NoError(t, err)
	return body
}

type sent struct {
	status  int
	refusal string
	body    string
}

// send signs body with secret at signedAt, lets edit change the request, and serves it.
func (f *serveFixture) send(t *testing.T, secret string, signedAt time.Time, body []byte, edit func(*http.Request)) sent {
	t.Helper()
	timestamp := strconv.FormatInt(signedAt.Unix(), 10)
	var named struct {
		RunID string `json:"run_id"`
	}
	if decode(body, &named) != nil || named.RunID == "" {
		named.RunID = "run_serve"
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/strait", strings.NewReader(string(body)))
	req.Header.Set(headerRunID, named.RunID)
	req.Header.Set(headerTimestamp, timestamp)
	req.Header.Set(headerSignature, crypto.SignRequest([]byte(secret), timestamp, named.RunID, body))
	req.Header.Set(headerRunToken, flowRunToken)
	if edit != nil {
		edit(req)
	}
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return sent{status: rec.Code, refusal: rec.Header().Get(headerRefusal), body: rec.Body.String()}
}

func TestServe_DISP145_SignedCallRunsTheCodeAndAnswersItsOutcome(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	f := newServeFixture(t, now)
	got := f.send(t, flowSecret, now, callBody(t, nil), nil)
	require.Equal(t, http.StatusOK, got.status, got.body)
	assert.Empty(t, got.refusal)
	var outcome Outcome
	require.NoError(t, decode([]byte(got.body), &outcome))
	assert.Equal(t, OutcomeCompleted, outcome.Outcome)
	assert.JSONEq(t, `{"order":"ord_1"}`, string(outcome.Output))
	assert.Equal(t, int32(1), f.runs.Load())
}

func TestServe_DISP146_BadSignatureIsRefusedBeforeAnyCode(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	body := callBody(t, nil)
	cases := map[string]struct {
		secret  string
		secrets []string
		body    []byte
		edit    func(*http.Request)
	}{
		"another secret":           {secret: "whsec_another_0123456789abcdef0123"},
		"a changed body":           {body: callBody(t, map[string]any{"input": map[string]any{"order": "ord_2"}})},
		"no signature header":      {edit: func(r *http.Request) { r.Header.Del(headerSignature) }},
		"no timestamp header":      {edit: func(r *http.Request) { r.Header.Del(headerTimestamp) }},
		"no run id header":         {edit: func(r *http.Request) { r.Header.Del(headerRunID) }},
		"another run id header":    {edit: func(r *http.Request) { r.Header.Set(headerRunID, "run_other") }},
		"a handler with no secret": {secrets: []string{""}},
		"a run id in the body that is not the signed one": {edit: func(r *http.Request) {
			changed := strings.Replace(string(body), "run_serve", "run_other", 1)
			r.Body = io.NopCloser(strings.NewReader(changed))
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newServeFixture(t, now, tc.secrets...)
			secret := flowSecret
			if tc.secret != "" {
				secret = tc.secret
			}
			edit := tc.edit
			if tc.body != nil {
				// Signed over the original body, sent with another.
				changed := string(tc.body)
				edit = func(r *http.Request) {
					r.Body = io.NopCloser(strings.NewReader(changed))
					r.ContentLength = int64(len(changed))
				}
			}
			got := f.send(t, secret, now, body, edit)
			assert.Equal(t, http.StatusUnauthorized, got.status, got.body)
			assert.Equal(t, RefusalInvalidSignature, got.refusal)
			assert.JSONEq(t, `{"protocol":"1.0","refusal":"invalid_signature"}`, got.body)
			assert.Zero(t, f.runs.Load(), "no customer code ran")
		})
	}
}

func TestServe_DISP147_DUR096_SkewOfThreeHundredSecondsEitherWay(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	cases := []struct {
		skew time.Duration
		want int
	}{
		{skew: -300 * time.Second, want: http.StatusOK},
		{skew: 300 * time.Second, want: http.StatusOK},
		{skew: -301 * time.Second, want: http.StatusUnauthorized},
		{skew: 301 * time.Second, want: http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.skew.String(), func(t *testing.T) {
			t.Parallel()
			f := newServeFixture(t, now)
			got := f.send(t, flowSecret, now.Add(tc.skew), callBody(t, nil), nil)
			assert.Equal(t, tc.want, got.status, got.body)
			if tc.want != http.StatusOK {
				assert.Equal(t, RefusalStaleSignature, got.refusal)
				assert.Zero(t, f.runs.Load())
			}
		})
	}
}

// The comparison itself is crypto.ConstantTimeEqual, whose test proves that every comparison goes
// through subtle.ConstantTimeCompare. This proves that serve() refuses near misses at any place.
func TestServe_DISP148_NearMissSignaturesAreRefused(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	body := callBody(t, nil)
	good := crypto.SignRequest([]byte(flowSecret), strconv.FormatInt(now.Unix(), 10), "run_serve", body)
	for _, at := range []int{3, 4, 30, len(good) - 1} {
		t.Run(strconv.Itoa(at), func(t *testing.T) {
			t.Parallel()
			near := []byte(good)
			near[at] = "01"[(strings.IndexByte("0123456789abcdef", near[at])+1)%2]
			if string(near) == good {
				near[at] = '2'
			}
			f := newServeFixture(t, now)
			got := f.send(t, flowSecret, now, body, func(r *http.Request) { r.Header.Set(headerSignature, string(near)) })
			assert.Equal(t, RefusalInvalidSignature, got.refusal)
			assert.Zero(t, f.runs.Load())
		})
	}
}

func TestServe_DISP149_SEC057_ReplayOfASignedCall(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	body := callBody(t, nil)

	t.Run("the same handler refuses the claim it ran", func(t *testing.T) {
		t.Parallel()
		f := newServeFixture(t, now)
		first := f.send(t, flowSecret, now, body, nil)
		require.Equal(t, http.StatusOK, first.status, first.body)
		again := f.send(t, flowSecret, now, body, nil)
		assert.Equal(t, http.StatusConflict, again.status)
		assert.Equal(t, RefusalDuplicateCall, again.refusal)
		assert.Equal(t, int32(1), f.runs.Load(), "the code ran once")
	})

	t.Run("another instance runs it, with the same step key, so a side effect happens once", func(t *testing.T) {
		t.Parallel()
		a, b := newServeFixture(t, now), newServeFixture(t, now)
		require.Equal(t, http.StatusOK, a.send(t, flowSecret, now, body, nil).status)
		require.Equal(t, http.StatusOK, b.send(t, flowSecret, now, body, nil).status)
		var keysA, keysB []string
		a.keys.Range(func(key, _ any) bool { keysA = append(keysA, key.(string)); return true })
		b.keys.Range(func(key, _ any) bool { keysB = append(keysB, key.(string)); return true })
		require.Len(t, keysA, 1)
		assert.Equal(t, keysA, keysB, "both tries of the step get one idempotency key")
		assert.Equal(t, "ik_serve_"+Key("", "charge", 0), keysA[0])
	})

	t.Run("a replay after the window is stale", func(t *testing.T) {
		t.Parallel()
		f := newServeFixture(t, now)
		require.Equal(t, http.StatusOK, f.send(t, flowSecret, now, body, nil).status)
		f.now = now.Add(301 * time.Second)
		got := f.send(t, flowSecret, now, body, nil)
		assert.Equal(t, RefusalStaleSignature, got.refusal)
		assert.Equal(t, int32(1), f.runs.Load())
	})

	t.Run("a refused call is not remembered", func(t *testing.T) {
		t.Parallel()
		f := newServeFixture(t, now)
		unknown := callBody(t, map[string]any{"workflow": "other"})
		got := f.send(t, flowSecret, now, unknown, nil)
		require.Equal(t, RefusalUnknownWorkflow, got.refusal)
		assert.Equal(t, http.StatusOK, f.send(t, flowSecret, now, body, nil).status)
	})

	t.Run("a new claim of the same run is a new call", func(t *testing.T) {
		t.Parallel()
		f := newServeFixture(t, now)
		require.Equal(t, http.StatusOK, f.send(t, flowSecret, now, body, nil).status)
		next := callBody(t, map[string]any{"claim": 2})
		assert.Equal(t, http.StatusOK, f.send(t, flowSecret, now, next, nil).status)
	})
}

func TestServe_SEC057_ClaimMemoryIsBoundedInTimeAndSize(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	m := newClaimSet(3, 10*time.Minute)
	require.True(t, m.remember("run_a", 1, now))
	assert.False(t, m.remember("run_a", 1, now), "a pair is remembered once")
	assert.True(t, m.seen("run_a", 1, now.Add(10*time.Minute-time.Second)))
	assert.False(t, m.seen("run_a", 1, now.Add(10*time.Minute)), "forgotten after ten minutes")

	require.True(t, m.remember("run_b", 1, now))
	require.True(t, m.remember("run_c", 1, now))
	require.True(t, m.remember("run_d", 1, now))
	require.True(t, m.remember("run_e", 1, now))
	assert.False(t, m.seen("run_b", 1, now), "the oldest pair goes when the memory is full")
	assert.True(t, m.seen("run_e", 1, now))
	assert.Len(t, m.at, 3)
}

func TestServe_RefusalsOfTheCall(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_797_156_000, 0)
	cases := map[string]struct {
		body    []byte
		status  int
		refusal string
		check   func(t *testing.T, refusal *Refusal)
	}{
		"another protocol version": {
			body: callBody(t, map[string]any{"protocol": "2.0"}), status: http.StatusBadRequest, refusal: RefusalProtocolUnsupported,
			check: func(t *testing.T, r *Refusal) {
				t.Helper()
				assert.Equal(t, Version, r.MinimumVersion)
				assert.Equal(t, Version, r.MaximumVersion)
			},
		},
		"no budget":       {body: callBody(t, map[string]any{"budget_ms": nil}), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"no journal":      {body: callBody(t, map[string]any{"journal": nil}), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"claim 0":         {body: callBody(t, map[string]any{"claim": 0}), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"not a run id":    {body: callBody(t, map[string]any{"run_id": "job_serve"}), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"not JSON":        {body: []byte(`{"protocol":`), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"two JSON values": {body: append(callBody(t, nil), []byte(` {}`)...), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"JSON 101 deep":   {body: callBody(t, map[string]any{"input": nested(maxJSONDepth)}), status: http.StatusBadRequest, refusal: RefusalInvalidCall},
		"text that is not UTF-8": {
			body: []byte(strings.Replace(string(callBody(t, nil)), "ord_1", "ord_\xff", 1)), status: http.StatusBadRequest, refusal: RefusalInvalidCall,
		},
		"a workflow this handler does not serve": {
			body: callBody(t, map[string]any{"workflow": "other"}), status: http.StatusNotFound, refusal: RefusalUnknownWorkflow,
		},
		"another code version": {
			body: callBody(t, map[string]any{"code_version": "v0"}), status: http.StatusGone, refusal: RefusalVersionGone,
			check: func(t *testing.T, r *Refusal) {
				t.Helper()
				assert.Equal(t, "v1", r.CodeVersion, "the refusal names the version that is here")
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newServeFixture(t, now)
			// The run id of the header is that of the body, when the body has one.
			got := f.send(t, flowSecret, now, tc.body, nil)
			assert.Equal(t, tc.status, got.status, got.body)
			assert.Equal(t, tc.refusal, got.refusal)
			assert.Zero(t, f.runs.Load())
			var refusal Refusal
			require.NoError(t, decode([]byte(got.body), &refusal))
			assert.Equal(t, tc.refusal, refusal.Refusal)
			if tc.check != nil {
				tc.check(t, &refusal)
			}
		})
	}

	t.Run("a body over 4 MiB", func(t *testing.T) {
		t.Parallel()
		f := newServeFixture(t, now)
		big := callBody(t, map[string]any{"input": strings.Repeat("x", maxCallBytes)})
		got := f.send(t, flowSecret, now, big, nil)
		assert.Equal(t, RefusalInvalidCall, got.refusal)
	})
}

// nested is a value of depth arrays, one in the other.
func nested(depth int) any {
	var value any = 1
	for range depth {
		value = []any{value}
	}
	return value
}
