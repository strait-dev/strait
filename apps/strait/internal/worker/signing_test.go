package worker

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

const signingTestPlaintext = "plain-endpoint-signing-secret"

func signingTestSealedSecret() string {
	return "enc:v1:" + base64.StdEncoding.EncodeToString([]byte("encrypted:"+signingTestPlaintext))
}

type signedCall struct {
	path      string
	timestamp string
	signature string
	runID     string
	body      []byte
}

func newSigningTestExecutorHTTP(t *testing.T, store *mockExecutorStore, rdb *redis.Client, client *http.Client) *Executor {
	t.Helper()
	pool := NewPool(1)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
	return NewExecutor(ExecutorConfig{
		JWTSigningKey:   testRunTokenKey,
		Pool:            pool,
		Store:           store,
		PollInterval:    time.Millisecond,
		RedisClient:     rdb,
		JobCacheTTL:     time.Minute,
		VersionCacheTTL: time.Minute,
		SecretDecryptor: fakeEndpointSecretDecryptor{},
		HTTPClient:      client,
	})
}

func newSigningTestExecutor(t *testing.T, store *mockExecutorStore) (*Executor, *redis.Client) {
	t.Helper()
	rdb := newSigningTestRedis(t)
	return newSigningTestExecutorOn(t, store, rdb), rdb
}

// newSigningTestExecutorOn builds an executor on a shared Redis, standing in
// for another worker process whose in-process cache is empty.
func newSigningTestExecutorOn(t *testing.T, store *mockExecutorStore, rdb *redis.Client) *Executor {
	t.Helper()
	pool := NewPool(1)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:   testRunTokenKey,
		Pool:            pool,
		Store:           store,
		PollInterval:    time.Millisecond,
		RedisClient:     rdb,
		JobCacheTTL:     time.Minute,
		VersionCacheTTL: time.Minute,
		SecretDecryptor: fakeEndpointSecretDecryptor{},
	})
	return exec
}

func signingTestJob(secret string) *domain.Job {
	return &domain.Job{
		ID:                    "job-sign",
		ProjectID:             "proj-sign",
		Name:                  "signed",
		Version:               2,
		EndpointURL:           "https://example.com/run",
		EndpointSigningSecret: secret,
		PreferredRegions:      []string{"eu-west-1"},
		CacheVersion:          9,
		UpdatedAt:             time.Unix(1700000000, 0).UTC(),
	}
}

// requireSignedDispatch makes the call a dispatch of job would make and checks
// both signing headers are present and verify against the plaintext secret.
func requireSignedDispatch(t *testing.T, exec *Executor, job *domain.Job, run *domain.JobRun) {
	t.Helper()
	headers, err := sentCallHeaders(exec, job, run)
	require.NoError(t, err)
	ts := headers.Get("X-Strait-Timestamp")
	require.NotEmpty(t, ts, "dispatch is missing X-Strait-Timestamp")
	require.NotEmpty(t, headers.Get("X-Strait-Signature"), "dispatch is missing X-Strait-Signature")
	assert.Equal(t, straitcrypto.SignRequest([]byte(signingTestPlaintext), ts, run.ID, run.Payload), headers.Get("X-Strait-Signature"))
}

func TestDispatchSigningFromJobCache(t *testing.T) {
	t.Parallel()

	t.Run("DISP-065 every dispatch of a job is signed when the job comes from the Redis cache", func(t *testing.T) {
		t.Parallel()

		var loads atomic.Int32
		store := &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				loads.Add(1)
				return signingTestJob(signingTestSealedSecret()), nil
			},
		}
		exec, _ := newSigningTestExecutor(t, store)
		run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-sign", JobVersion: 2, Attempt: 1, Payload: []byte(`{"n":1}`)}

		for attempt := 1; attempt <= 4; attempt++ {
			run.Attempt = attempt
			job, err := exec.resolveJobForRun(t.Context(), run)
			require.NoError(t, err)
			requireSignedDispatch(t, exec, job, run)
		}
		assert.EqualValues(t, 1, loads.Load(), "attempts after the first must be served from the cache")
	})

	t.Run("DISP-065 a job from the pinned version cache is signed", func(t *testing.T) {
		t.Parallel()

		var loads atomic.Int32
		store := &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				current := signingTestJob(signingTestSealedSecret())
				current.Version = 3
				return current, nil
			},
			getJobAtVersionFn: func(context.Context, string, int) (*domain.Job, error) {
				loads.Add(1)
				return signingTestJob(signingTestSealedSecret()), nil
			},
		}
		first, rdb := newSigningTestExecutor(t, store)
		second := newSigningTestExecutorOn(t, store, rdb)
		run := &domain.JobRun{ProjectID: testProjectID, ID: "run-2", JobID: "job-sign", JobVersion: 2, Attempt: 1, Payload: []byte(`{"n":2}`)}

		for attempt, exec := range []*Executor{first, second, second} {
			run.Attempt = attempt + 1
			job, err := exec.resolveJobForRun(t.Context(), run)
			require.NoError(t, err)
			require.Equal(t, 2, job.Version)
			requireSignedDispatch(t, exec, job, run)
		}
		assert.EqualValues(t, 1, loads.Load(), "the second process must be served from the shared version cache")
	})

	t.Run("DISP-065 preferred regions and cache version survive the cache", func(t *testing.T) {
		t.Parallel()

		cache := newTierJobCache(time.Minute, workerCacheDeps{Redis: newSigningTestRedis(t)})
		require.NoError(t, cache.Set(t.Context(), "job-sign", signingTestJob(signingTestSealedSecret())))

		got, err := cache.Get(t.Context(), "job-sign")
		require.NoError(t, err)
		assert.Equal(t, []string{"eu-west-1"}, got.PreferredRegions)
		assert.EqualValues(t, 9, got.CacheVersion)
		assert.Equal(t, signingTestSealedSecret(), got.EndpointSigningSecret)
	})

	t.Run("DISP-067 the plaintext secret is never written to Redis", func(t *testing.T) {
		t.Parallel()

		store := &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				return signingTestJob(signingTestSealedSecret()), nil
			},
		}
		exec, rdb := newSigningTestExecutor(t, store)
		run := &domain.JobRun{ProjectID: testProjectID, ID: "run-3", JobID: "job-sign", JobVersion: 2, Attempt: 1}
		_, err := exec.resolveJobForRun(t.Context(), run)
		require.NoError(t, err)

		keys, err := rdb.Keys(t.Context(), "*").Result()
		require.NoError(t, err)
		require.NotEmpty(t, keys)
		sealedSeen := false
		for _, key := range keys {
			raw, err := rdb.Get(t.Context(), key).Result()
			if err != nil {
				continue
			}
			assert.NotContains(t, raw, signingTestPlaintext, "plaintext secret found in Redis key %s", key)
			if strings.Contains(raw, signingTestSealedSecret()) {
				sealedSeen = true
			}
		}
		assert.True(t, sealedSeen, "the sealed secret must be what the cache keeps")
	})

	t.Run("DISP-067 a legacy plaintext secret is reloaded from the database, never cached", func(t *testing.T) {
		t.Parallel()

		var loads atomic.Int32
		store := &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) {
				loads.Add(1)
				return signingTestJob(signingTestPlaintext), nil
			},
		}
		exec, rdb := newSigningTestExecutor(t, store)
		run := &domain.JobRun{ProjectID: testProjectID, ID: "run-4", JobID: "job-sign", JobVersion: 2, Attempt: 1, Payload: []byte(`{}`)}

		for attempt := 1; attempt <= 3; attempt++ {
			run.Attempt = attempt
			job, err := exec.resolveJobForRun(t.Context(), run)
			require.NoError(t, err)
			requireSignedDispatch(t, exec, job, run)
		}
		assert.EqualValues(t, 3, loads.Load(), "a job with an unsealed secret is read from the database every time")

		keys, err := rdb.Keys(t.Context(), "*").Result()
		require.NoError(t, err)
		for _, key := range keys {
			raw, err := rdb.Get(t.Context(), key).Result()
			if err != nil {
				continue
			}
			assert.NotContains(t, raw, signingTestPlaintext, "plaintext secret found in Redis key %s", key)
		}
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestDispatchSignsEveryAttemptAndFallbackFromJobCache(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var calls []signedCall
	record := func(w http.ResponseWriter, r *http.Request, status int) {
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		mu.Lock()
		calls = append(calls, signedCall{
			path:      r.URL.Path,
			timestamp: r.Header.Get("X-Strait-Timestamp"),
			signature: r.Header.Get("X-Strait-Signature"),
			runID:     r.Header.Get("X-Run-Id"),
			body:      body,
		})
		mu.Unlock()
		w.WriteHeader(status)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fallback" {
			record(w, r, http.StatusOK)
			return
		}
		record(w, r, http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)

	store := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			job := signingTestJob(signingTestSealedSecret())
			job.EndpointURL = server.URL + "/primary"
			job.FallbackEndpointURL = server.URL + "/fallback"
			job.MaxAttempts = 3
			job.TimeoutSecs = 5
			return job, nil
		},
	}
	rdb := newSigningTestRedis(t)
	// Two engine processes share the Redis cache; the second never loads the
	// job from the database, so it dispatches from the cache alone.
	first := newSigningTestExecutorHTTP(t, store, rdb, server.Client())
	second := newSigningTestExecutorHTTP(t, store, rdb, server.Client())

	runFor := func(attempt int) *domain.JobRun {
		run := testRun(attempt)
		run.JobID = "job-sign"
		run.JobVersion = 2
		return run
	}
	first.execute(context.Background(), runFor(1))
	time.Sleep(1100 * time.Millisecond)
	second.execute(context.Background(), runFor(2))

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, calls, 4, "each attempt calls the primary and then the fallback")
	for i, c := range calls {
		require.NotEmpty(t, c.timestamp, "call %d (%s) has no timestamp", i, c.path)
		require.NotEmpty(t, c.signature, "call %d (%s) has no signature", i, c.path)
		assert.Equal(t, straitcrypto.SignRequest([]byte(signingTestPlaintext), c.timestamp, c.runID, c.body), c.signature, "call %d (%s)", i, c.path)
	}
	assert.Equal(t, "/primary", calls[2].path)
	assert.Equal(t, "/fallback", calls[3].path)

	t.Run("DISP-065 a fresh timestamp is signed on every attempt", func(t *testing.T) {
		assert.NotEqual(t, calls[0].timestamp, calls[2].timestamp)
	})
	t.Run("DISP-065 the fallback call is signed", func(t *testing.T) {
		assert.NotEmpty(t, calls[1].signature)
		assert.NotEmpty(t, calls[3].signature)
	})
}

func newSigningTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}
