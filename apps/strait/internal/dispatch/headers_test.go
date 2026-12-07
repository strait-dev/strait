package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	workergrpc "strait/internal/api/grpc"
	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testSecret      = "endpoint-signing-secret"
	testRunTokenKey = "run-token-key-0123456789abcdef0123"
)

// headerRecorder is an endpoint that keeps the headers of every call.
type headerRecorder struct {
	mu    sync.Mutex
	calls []http.Header
}

func newHeaderRecorder(t *testing.T) (*headerRecorder, *HTTPTarget) {
	t.Helper()
	recorder := &headerRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		recorder.calls = append(recorder.calls, r.Header.Clone())
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return recorder, testHTTPTarget(srv.Client(), srv.URL)
}

func (r *headerRecorder) all() []http.Header {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func testHTTPTarget(client *http.Client, url string) *HTTPTarget {
	return &HTTPTarget{
		Client:            client,
		URL:               url,
		SigningSecret:     testSecret,
		RunTokenKey:       testRunTokenKey,
		RunTokenExpiresAt: time.Now().Add(time.Minute),
	}
}

func runKey(t *testing.T, runID string) string {
	t.Helper()
	key, err := straitcrypto.IdempotencyKey(straitcrypto.IdempotencySubject{ProjectID: "proj-1", RunID: runID})
	require.NoError(t, err)
	return key
}

// keyRecordingWorkers is a worker plane that keeps the key of every assignment.
type keyRecordingWorkers struct {
	keys []string
}

func (w *keyRecordingWorkers) WorkerDispatch(ctx context.Context, _ *domain.JobRun, _ *domain.Job) (any, error) {
	key, _ := workergrpc.IdempotencyKeyFromContext(ctx)
	w.keys = append(w.keys, key)
	return struct{}{}, nil
}

func (w *keyRecordingWorkers) ResultStatus(any) string          { return workerResultStatusSuccess }
func (w *keyRecordingWorkers) ResultError(any) string           { return "" }
func (w *keyRecordingWorkers) ResultOutput(any) json.RawMessage { return nil }

func TestIdempotencyKeyOnEveryCall(t *testing.T) {
	t.Parallel()

	t.Run("DISP-073 attempts of one run send the same key and a replay sends another", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		for attempt := 1; attempt <= 3; attempt++ {
			opts := testOptions()
			opts.Key = runKey(t, "run-1")
			opts.Attempt = attempt
			_, err := Call(context.Background(), target, nil, opts)
			require.NoError(t, err)
		}
		replay := testOptions()
		replay.Key = runKey(t, "run-replay")
		_, err := Call(context.Background(), target, nil, replay)
		require.NoError(t, err)

		calls := recorder.all()
		require.Len(t, calls, 4)
		assert.Equal(t, runKey(t, "run-1"), calls[0].Get(HeaderIdempotencyKey))
		assert.Equal(t, calls[0].Get(HeaderIdempotencyKey), calls[2].Get(HeaderIdempotencyKey))
		assert.NotEqual(t, calls[0].Get(HeaderIdempotencyKey), calls[3].Get(HeaderIdempotencyKey))
		assert.Equal(t, "3", calls[2].Get("X-Attempt"))
	})

	t.Run("DISP-074 the HTTP header, the worker assignment and the fake record carry one key", func(t *testing.T) {
		t.Parallel()
		recorder, httpTarget := newHeaderRecorder(t)
		workers := &keyRecordingWorkers{}
		workerTarget := &WorkerTarget{Workers: workers, Run: &domain.JobRun{ID: "run-1"}, Job: &domain.Job{ID: "job-1"}}
		fake := NewFakeTarget()
		opts := testOptions()
		opts.Key = runKey(t, "run-1")

		for _, target := range []Target{httpTarget, workerTarget, fake} {
			_, err := Call(context.Background(), target, nil, opts)
			require.NoError(t, err)
		}

		assert.Equal(t, opts.Key, recorder.all()[0].Get("Strait-Idempotency-Key"))
		assert.Equal(t, []string{opts.Key}, workers.keys)
		assert.Equal(t, opts.Key, fake.Calls()[0].Key)
	})

	t.Run("DISP-155 a repeated call sends the caller's key both times", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		for range 2 {
			_, err := Call(context.Background(), target, nil, testOptions())
			require.NoError(t, err)
		}
		calls := recorder.all()
		require.Len(t, calls, 2)
		assert.Equal(t, testOptions().Key, calls[0].Get(HeaderIdempotencyKey))
		assert.Equal(t, testOptions().Key, calls[1].Get(HeaderIdempotencyKey))
	})

	t.Run("DISP-155 a call without a key is refused and none is invented", func(t *testing.T) {
		t.Parallel()
		fake := NewFakeTarget()
		opts := testOptions()
		opts.Key = ""

		_, err := Call(context.Background(), fake, nil, opts)

		require.ErrorIs(t, err, ErrMissingKey)
		assert.Empty(t, fake.Calls())
	})

	t.Run("DISP-073 a job header cannot replace the key", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		target.Header = map[string]string{"strait-idempotency-key": "forged", "X-Secret-A": "v"}

		_, err := Call(context.Background(), target, nil, testOptions())

		require.NoError(t, err)
		headers := recorder.all()[0]
		assert.Equal(t, []string{testOptions().Key}, headers.Values(HeaderIdempotencyKey))
		assert.Equal(t, "v", headers.Get("X-Secret-A"))
	})
}
