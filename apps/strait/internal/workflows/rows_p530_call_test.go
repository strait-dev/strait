package workflows

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

const p530RunID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

// p530Store is a call store whose end reads the state of the run the test sets, and keeps what each end asked for.
type p530Store struct {
	mu      sync.Mutex
	run     store.WorkflowCallRun
	secrets store.WorkflowSigningSecrets
	state   store.WorkflowCallState
	ends    []store.WorkflowCallEnd
	moves   []store.WorkflowCallMove
}

func newP530Store(url string, attempt, maxAttempts int) *p530Store {
	return &p530Store{
		run: store.WorkflowCallRun{
			RunID: p530RunID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", EnvironmentID: "env", Workflow: "checkout",
			CodeVersion: "v1", State: domain.RunStateRunning, Attempt: attempt, MaxAttempts: maxAttempts, Claim: 4,
			IdempotencyKey: "ik_p530", Payload: json.RawMessage(`{"order":1}`), Mode: domain.ExecutionModeHTTP, EndpointID: "ep",
		},
		secrets: store.WorkflowSigningSecrets{URL: url, Current: straitcrypto.NewSecret([]byte("whsec_x"))},
		state: store.WorkflowCallState{
			State: domain.RunStateRunning, Held: true, Attempt: attempt, MaxAttempts: maxAttempts,
		},
	}
}

func (f *p530Store) GetWorkflowCallRun(context.Context, string) (*store.WorkflowCallRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	run := f.run
	return &run, nil
}

func (f *p530Store) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{}, nil
}

func (f *p530Store) OpenWorkflowEndpoint(context.Context, store.TenantScope, string) (store.WorkflowSigningSecrets, error) {
	return f.secrets, nil
}

func (f *p530Store) EndWorkflowCall(_ context.Context, _ store.ProjectScope, end store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	move := decide(f.state)
	f.ends = append(f.ends, end)
	f.moves = append(f.moves, move)
	return move, nil
}

// at sets the attempt the next call is made on.
func (f *p530Store) at(attempt int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.run.Attempt, f.state.Attempt = attempt, attempt
}

// p530Seen is a request as the endpoint of a test saw it.
type p530Seen struct {
	key         string
	traceparent string
	body        []byte
}

// recordingTransport records each request and sends it on to the transport under it.
type recordingTransport struct {
	next http.RoundTripper
	mu   sync.Mutex
	seen []p530Seen
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	req.Body = io.NopCloser(strings.NewReader(string(body)))
	r.mu.Lock()
	r.seen = append(r.seen, p530Seen{
		key: req.Header.Get(HeaderIdempotencyKey), traceparent: req.Header.Get("Traceparent"), body: body,
	})
	r.mu.Unlock()
	return r.next.RoundTrip(req)
}

func (r *recordingTransport) requests() []p530Seen {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]p530Seen{}, r.seen...)
}

func p530Engine(t *testing.T, db CallStore, transport http.RoundTripper) *Engine {
	t.Helper()
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: &http.Client{Transport: transport}})
	require.NoError(t, err)
	return engine
}

// WFL-001: the first call of a run carries an empty journal and the idempotency key of the run, in its body and in
// its header. A run triggered without a key is called with its public id.
func TestEngineRunCall_WFL001_FirstCallCarriesAnEmptyJournalAndTheKey(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		key  string
		want func(t *testing.T, key string)
	}{
		{"WFL-001 the key the trigger gave", "ik_p530_trigger", func(t *testing.T, key string) {
			t.Helper()
			assert.Equal(t, "ik_p530_trigger", key)
		}},
		{"WFL-001 a run without a key is called with its public id", "", func(t *testing.T, key string) {
			t.Helper()
			assert.True(t, strings.HasPrefix(key, "run_"), key)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newP530Store("https://example.com/api/strait", 1, 3)
			db.run.IdempotencyKey = tc.key
			rec := &recordingTransport{next: roundTrip(func(*http.Request) (*http.Response, error) {
				return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`), nil
			})}
			_, err := p530Engine(t, db, rec).RunCall(t.Context(), p530RunID, 4)
			require.NoError(t, err)

			seen := rec.requests()
			require.Len(t, seen, 1)
			var raw map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(seen[0].body, &raw))
			assert.JSONEq(t, `[]`, string(raw["journal"]), "the first call carries no row of the journal")
			assert.JSONEq(t, `0`, string(raw["steps"]))
			var body CallBody
			require.NoError(t, json.Unmarshal(seen[0].body, &body))
			assert.Equal(t, seen[0].key, body.IdempotencyKey, "the header is a copy of the body")
			tc.want(t, seen[0].key)
		})
	}
}

// WFL-007: the endpoint of the first call refuses the connection. The attempt fails with reason unreachable, the
// run retries by the policy of its workflow with the same key, and at the last attempt it ends dead_letter. The call saved
// nothing, so the journal is not touched.
func TestEngineRunCall_WFL007_AnUnreachableEndpointRetriesWithTheSameKeyThenDeadLetters(t *testing.T) {
	t.Parallel()
	closed := httptest.NewServer(http.NotFoundHandler())
	url := closed.URL
	closed.Close()

	db := newP530Store(url, 1, 3)
	db.run.Retry = json.RawMessage(`{"max_attempts":3}`)
	rec := &recordingTransport{next: http.DefaultTransport.(*http.Transport).Clone()}
	engine := p530Engine(t, db, rec)

	move, err := engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, move.To, "an attempt is left: retry")
	assert.True(t, move.NextAttempt)
	require.NotNil(t, move.DueAt)

	db.at(2)
	move, err = engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, move.To)

	db.at(3)
	move, err = engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, move.To, "the last attempt ends dead_letter")
	assert.Equal(t, domain.FailureReasonUnreachable, move.Reason)

	seen := rec.requests()
	require.Len(t, seen, 3, "each attempt made its call")
	for _, s := range seen {
		assert.Equal(t, "ik_p530", s.key, "every attempt sends the same key")
	}
	for _, end := range db.ends {
		assert.Empty(t, end.Steps, "a call that got no answer looks at no row")
	}
}

// WFL-007: without a retry policy, a run outlives a restart of its app. Each call that finds no app waits twice as
// long as the one before, about 8 and a half minutes in all, and the tenth ends the run. A policy the customer wrote
// is followed as it is, and an app that answers 500 or is too slow still stops at three.
func TestEngineRunCall_WFL007_ARestartOfTheAppEndsNoRun(t *testing.T) {
	t.Parallel()
	closed := httptest.NewServer(http.NotFoundHandler())
	gone := closed.URL
	closed.Close()
	answering := func(status int) string {
		app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		t.Cleanup(app.Close)
		return app.URL
	}
	broken := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	t.Cleanup(broken.Close)
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The server sees that the client left only once the body is read.
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	t.Cleanup(slow.Close)

	for _, tc := range []struct {
		name, url, retry string
		maxAttempts      int
		calls            int
	}{
		{"no app listens", gone, "", 3, 10},
		{"the app dies during the call", broken.URL, "", 3, 10},
		{"a proxy has no app", answering(http.StatusBadGateway), "", 3, 10},
		{"a proxy takes the app out", answering(http.StatusServiceUnavailable), "null", 3, 10},
		{"the code of the app fails", answering(http.StatusInternalServerError), "", 3, 3},
		{"the app is too slow", slow.URL, "", 3, 3},
		{"the customer wrote a policy", gone, `{"backoff":"fixed"}`, 3, 3},
		{"the customer wrote five attempts", gone, `{"max_attempts":5}`, 5, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newP530Store(tc.url, 1, tc.maxAttempts)
			db.run.Timeout = 200 * time.Millisecond
			if tc.retry != "" {
				db.run.Retry = json.RawMessage(tc.retry)
			}
			now := time.Unix(1_800_000_000, 0)
			engine, err := NewEngine(db, EngineConfig{
				RunTokenKey: "key", Client: &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()},
				Now: func() time.Time { return now }, Random: func() float64 { return 0.5 },
			})
			require.NoError(t, err)

			var waited time.Duration
			for call := 1; call < tc.calls; call++ {
				db.at(call)
				move, err := engine.RunCall(t.Context(), p530RunID, 4)
				require.NoError(t, err)
				require.Equal(t, domain.RunStateQueued, move.To, "call %d is not the last", call)
				require.NotNil(t, move.DueAt)
				waited += move.DueAt.Sub(now)
			}
			db.at(tc.calls)
			move, err := engine.RunCall(t.Context(), p530RunID, 4)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateDeadLetter, move.To)
			assert.Equal(t, domain.FailureReasonUnreachable, move.Reason)
			if tc.calls == domain.DefaultWorkflowUnreachedAttempts {
				assert.Equal(t, 511*time.Second, waited, "1 s doubling, nine times")
			}
		})
	}
}

// WFL-008: an endpoint at a private address is refused by the guard of the client: no request reaches it, the call
// fails as unreachable, and the last attempt ends dead_letter with that reason.
func TestEngineRunCall_WFL008_APrivateEndpointIsNeverCalled(t *testing.T) {
	t.Parallel()
	var hits int
	var mu sync.Mutex
	private := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
	}))
	t.Cleanup(private.Close)

	db := newP530Store(private.URL, 3, 3)
	// No client is given, so the engine builds the guarded one that production uses.
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key"})
	require.NoError(t, err)

	move, err := engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonUnreachable, move.Reason)
	mu.Lock()
	defer mu.Unlock()
	assert.Zero(t, hits, "no call leaves Strait for a private address")
}

// WFL-016: a call that runs longer than its timeout is cut. The attempt fails as unreachable and may retry, and
// nothing is saved, so no step is marked completed.
func TestEngineRunCall_WFL016_ACallOverItsTimeoutFailsAndMayRetry(t *testing.T) {
	t.Parallel()
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	t.Cleanup(slow.Close)

	db := newP530Store(slow.URL, 1, 3)
	db.run.Timeout = 100 * time.Millisecond
	// The endpoint is local, so the SSRF guard is not part of this row.
	engine := p530Engine(t, db, http.DefaultTransport.(*http.Transport).Clone())

	start := time.Now()
	move, err := engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 3*time.Second, "the call was cut at its timeout")
	assert.Equal(t, domain.RunStateQueued, move.To, "the attempt may retry")
	assert.True(t, move.NextAttempt)
	require.Len(t, db.ends, 1)
	assert.Empty(t, db.ends[0].Steps, "the attempt saved no step")

	db.at(3)
	move, err = engine.RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateDeadLetter, move.To)
	assert.Equal(t, domain.FailureReasonUnreachable, move.Reason, "a timeout is reason unreachable")
}

// WFL-025: each call of a run carries the W3C traceparent of the trace the run belongs to, so the spans of the
// customer join it and every call of the run shares one trace id. The run's trace is the one its metadata carries,
// which the executor puts in the context of the call.
//
//nolint:paralleltest // sets the process-wide trace propagator
func TestEngineRunCall_WFL025_EveryCallCarriesTheTraceOfTheRun(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const parent = "00-" + traceID + "-00f067aa0ba902b7-01"
	provider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	db := newP530Store("https://example.com/api/strait", 1, 3)
	rec := &recordingTransport{next: roundTrip(func(*http.Request) (*http.Response, error) {
		return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`), nil
	})}
	engine := p530Engine(t, db, rec)

	for range 3 {
		ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": parent})
		ctx, span := provider.Tracer("test").Start(ctx, "executor.Execute")
		_, err := engine.RunCall(ctx, p530RunID, 4)
		span.End()
		require.NoError(t, err)
	}

	seen := rec.requests()
	require.Len(t, seen, 3)
	spans := map[string]bool{}
	for _, s := range seen {
		require.NotEmpty(t, s.traceparent, "the call carries a traceparent")
		fields := strings.Split(s.traceparent, "-")
		require.Len(t, fields, 4, s.traceparent)
		assert.Equal(t, traceID, fields[1], "every call of the run is in the trace of the run")
		spans[fields[2]] = true
	}
	assert.Len(t, spans, 3, "each call is its own span of that trace")
}
