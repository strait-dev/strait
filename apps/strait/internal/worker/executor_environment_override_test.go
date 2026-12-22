package worker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

func TestExecutor_EnvironmentOverride_Success_DISP015(t *testing.T) {
	t.Parallel()
	// The override server should receive the request, not the original.
	overrideCalled := false
	overrideServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		overrideCalled = true
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"override"}`))
	}))
	defer overrideServer.Close()

	originalServer := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		assert.Fail(t,

			"original server should not be called when override is active")
	}))
	defer originalServer.Close()

	overrideParsed, err := url.Parse(overrideServer.URL)
	require.NoError(
		t, err)

	overrideURL := "http://example.com:8080"

	transport := overrideServer.Client().Transport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", overrideParsed.Host)
	}
	client := &http.Client{Transport: transport}

	store := &mockExecutorStore{}
	store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
		job := testJob(originalServer.URL, 1, 5)
		job.EnvironmentID = "env-1"
		return job, nil
	}
	store.getResolvedEnvVarsFn = func(_ context.Context, id string) (map[string]string, error) {
		require.Equal(t,
			"env-1",
			id)

		return map[string]string{"ENDPOINT_URL": overrideURL}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, client)
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
	require.True(t,
		overrideCalled,
	)
}

func TestExecutor_EnvironmentOverride_WithSecretsUsesOriginalEndpoint_DISP016(t *testing.T) {
	t.Parallel()

	var overrideCalled atomic.Bool
	overrideServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		overrideCalled.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer overrideServer.Close()

	var originalSecretHeader atomic.Value
	originalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originalSecretHeader.Store(r.Header.Get("X-Secret-Api_key"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"original"}`))
	}))
	defer originalServer.Close()

	overrideURL := "http://example.com:8080"

	store := &mockExecutorStore{}
	store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
		job := testJob(originalServer.URL, 1, 5)
		job.EnvironmentID = "env-1"
		return job, nil
	}
	store.getResolvedEnvVarsFn = func(_ context.Context, id string) (map[string]string, error) {
		require.Equal(t,
			"env-1",
			id)

		return map[string]string{"ENDPOINT_URL": overrideURL}, nil
	}
	store.listSecretsFn = func(_ context.Context, jobID, environment string) ([]domain.JobSecret, error) {
		require.False(t,
			jobID !=
				"job-1" ||
				environment !=
					"env-1")

		return []domain.JobSecret{{SecretKey: "API_KEY", Value: domain.NewSecretValue([]byte("super-secret"))}}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, originalServer.Client())
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
	require.False(t,
		overrideCalled.
			Load())

	if got, _ := originalSecretHeader.Load().(string); got != "super-secret" {
		require.Failf(t, "test failure",

			"original endpoint secret header = %q, want super-secret", got)
	}
}

func TestExecutor_EnvironmentOverride_ErrorFallsBackToOriginal_DISP018(t *testing.T) {
	t.Parallel()
	// When env resolution fails, the original endpoint should be used.
	originalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"original"}`))
	}))
	defer originalServer.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
		job := testJob(originalServer.URL, 1, 5)
		job.EnvironmentID = "env-1"
		return job, nil
	}
	store.getResolvedEnvVarsFn = func(_ context.Context, _ string) (map[string]string, error) {
		return nil, errors.New("env resolution failed")
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, originalServer.Client())
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

func TestExecutor_UnopenedValuesSendNothing(t *testing.T) {
	t.Parallel()
	notOpened := fmt.Errorf("%w: key store is unavailable", orcstore.ErrValueNotOpened)
	cases := map[string]func(store *mockExecutorStore){
		"PROJ-062 an endpoint override that cannot be opened": func(store *mockExecutorStore) {
			store.getResolvedEnvVarsFn = func(_ context.Context, _ string) (map[string]string, error) {
				return nil, notOpened
			}
		},
		"PROJ-062 a job secret that cannot be opened": func(store *mockExecutorStore) {
			store.listSecretsFn = func(_ context.Context, _, _ string) ([]domain.JobSecret, error) {
				return nil, notOpened
			}
		},
	}
	for name, arrange := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int32
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer endpoint.Close()

			store := &mockExecutorStore{}
			store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
				job := testJob(endpoint.URL, 1, 5)
				job.EnvironmentID = "env-1"
				return job, nil
			}
			arrange(store)

			exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, endpoint.Client())

			exec.execute(context.Background(), testRun(1))

			require.Zero(t, requests.Load())
			for _, call := range store.statusUpdates() {
				require.NotEqual(t, domain.RunStateCompleted, call.to)
			}
		})
	}
}

func TestExecutor_EnvironmentOverride_SSRFBlocked_DISP017(t *testing.T) {
	t.Parallel()
	// Override to a private IP should be rejected; original endpoint used.
	originalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"original"}`))
	}))
	defer originalServer.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
		job := testJob(originalServer.URL, 1, 5)
		job.EnvironmentID = "env-1"
		return job, nil
	}
	store.getResolvedEnvVarsFn = func(_ context.Context, _ string) (map[string]string, error) {
		// Try to override to AWS metadata endpoint (SSRF attack)
		return map[string]string{"ENDPOINT_URL": "http://169.254.169.254/latest/meta-data/"}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, originalServer.Client())
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)

	// Should complete using original endpoint, not the blocked override.
}

func TestExecutor_EnvironmentOverride_EmptyValueKeepsOriginal(t *testing.T) {
	t.Parallel()
	// Empty ENDPOINT_URL should not override.
	originalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"from":"original"}`))
	}))
	defer originalServer.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(_ context.Context, _ string) (*domain.Job, error) {
		job := testJob(originalServer.URL, 1, 5)
		job.EnvironmentID = "env-1"
		return job, nil
	}
	store.getResolvedEnvVarsFn = func(_ context.Context, _ string) (map[string]string, error) {
		return map[string]string{"ENDPOINT_URL": ""}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, originalServer.Client())
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

// Every run of a job with an environment asks for the override, so the read is shared for a second. Most
// environments have none, and that answer is kept too. A failed read is not: the next run asks again.
func TestExecutor_EnvironmentOverride_IsReadOncePerSecond(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		variables := map[string]string{}
		var fail error
		reads := map[string]int{}
		store := &mockExecutorStore{getResolvedEnvVarsFn: func(_ context.Context, id string) (map[string]string, error) {
			reads[id]++
			return maps.Clone(variables), fail
		}}
		exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store})
		endpoint := func(project, environment string) string {
			job := testJob("https://93.184.216.34/own", 1, 5)
			job.ProjectID, job.EnvironmentID = project, environment
			require.NoError(t, exec.applyEnvironmentEndpointOverride(t.Context(), testRun(1), job))
			return job.EndpointURL
		}

		fail = errors.New("database away")
		require.Equal(t, "https://93.184.216.34/own", endpoint("p", "env"))
		fail = nil
		for range 100 {
			require.Equal(t, "https://93.184.216.34/own", endpoint("p", "env"))
		}
		assert.Equal(t, 2, reads["env"], "the failed read and one for the hundred runs")

		variables["ENDPOINT_URL"] = "https://93.184.216.34/override"
		time.Sleep(dispatchMetadataCacheTTL + time.Millisecond)
		for range 100 {
			require.Equal(t, "https://93.184.216.34/override", endpoint("p", "env"))
		}
		assert.Equal(t, 3, reads["env"])

		endpoint("other", "env")
		assert.Equal(t, 4, reads["env"], "another project never gets the answer of this one")
	})
}
