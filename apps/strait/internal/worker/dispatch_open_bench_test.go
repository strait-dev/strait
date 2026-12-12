//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/crypto/kmsfake"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// meteredKeys counts the calls a key provider gets and delays each one, as a
// remote key store would.
type meteredKeys struct {
	crypto.KeyProvider
	delay time.Duration
	calls atomic.Int64
}

func (m *meteredKeys) call() {
	m.calls.Add(1)
	time.Sleep(m.delay)
}

func (m *meteredKeys) UnwrapDataKey(ctx context.Context, scope crypto.KeyScope, wrapped crypto.WrappedKey) (crypto.Secret, error) {
	m.call()
	return m.KeyProvider.UnwrapDataKey(ctx, scope, wrapped)
}

// meteredBatchKeys is meteredKeys over a provider that unwraps in batches, so
// that wrapping a provider does not hide it.
type meteredBatchKeys struct {
	*meteredKeys
	batch crypto.BatchKeyProvider
}

func (m meteredBatchKeys) UnwrapDataKeys(ctx context.Context, scope crypto.KeyScope, wrapped []crypto.WrappedKey) ([]crypto.Secret, error) {
	m.call()
	return m.batch.UnwrapDataKeys(ctx, scope, wrapped)
}

func meter(inner crypto.KeyProvider, delay time.Duration) (crypto.KeyProvider, *atomic.Int64) {
	metered := &meteredKeys{KeyProvider: inner, delay: delay}
	if batch, ok := inner.(crypto.BatchKeyProvider); ok {
		return meteredBatchKeys{meteredKeys: metered, batch: batch}, &metered.calls
	}
	return metered, &metered.calls
}

// BenchmarkDispatchOpen opens what one HTTP dispatch opens with an empty secret
// cache: the endpoint override of an environment with 20 variables, and the 10
// secrets of its job.
func BenchmarkDispatchOpen(b *testing.B) {
	const (
		variables = 20
		secrets   = 10
	)
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "worker-dispatch-open")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })

	local, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("0123456789abcdef0123456789abcdef"))
	require.NoError(b, err)
	fake := kmsfake.New()
	b.Cleanup(fake.Close)
	kms, err := crypto.NewKMSKeyProvider(fake.Client(), fake.CreateKey())
	require.NoError(b, err)

	for _, bench := range []struct {
		name  string
		keys  crypto.KeyProvider
		delay time.Duration
	}{
		{name: "local", keys: local},
		// 5 ms is a same-region KMS call.
		{name: "kms-5ms", keys: kms, delay: 5 * time.Millisecond},
	} {
		b.Run(bench.name, func(b *testing.B) {
			require.NoError(b, db.CleanTables(ctx))
			keys, calls := meter(bench.keys, bench.delay)
			counter := &testutil.RoundTrips{}
			pool, err := db.TracedPool(ctx, counter)
			require.NoError(b, err)
			b.Cleanup(pool.Close)
			st := store.New(pool)
			st.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))

			projectID := testutil.ID("dispatch-open-project")
			projectScope, err := store.NewProjectScope(projectID)
			require.NoError(b, err)
			environment := &domain.Environment{Name: "bench", Slug: "bench", Variables: map[string]string{
				"ENDPOINT_URL": "https://93.184.216.34/override",
			}}
			for i := len(environment.Variables); i < variables; i++ {
				environment.Variables[fmt.Sprintf("VARIABLE_%02d", i)] = "value of one environment variable"
			}
			require.NoError(b, st.CreateEnvironment(ctx, projectScope, environment))
			job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
			job.EnvironmentID = environment.ID
			require.NoError(b, st.CreateJob(ctx, job))
			for i := range secrets {
				require.NoError(b, st.CreateJobSecret(ctx, projectScope, &domain.JobSecret{
					JobID:       job.ID,
					Environment: environment.ID,
					SecretKey:   fmt.Sprintf("SECRET_%02d", i),
					Value:       domain.NewSecretValue([]byte("value of one job secret")),
				}))
			}

			executor := worker.NewExecutor(worker.ExecutorConfig{Store: st})
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.DiscardHandler))
			b.Cleanup(func() { slog.SetDefault(previous) })
			executor.SetLoggerForTest(slog.Default())
			run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Attempt: 1}
			open := func() {
				executor.ResetSecretCacheForTest()
				dispatched := *job
				headers, err := executor.OpenDispatchValuesForTest(ctx, run, &dispatched)
				require.NoError(b, err)
				require.Len(b, headers, secrets)
			}

			open()
			counter.Reset()
			calls.Store(0)
			b.ReportAllocs()
			for b.Loop() {
				open()
			}
			counter.Report(b, b.N)
			b.ReportMetric(float64(calls.Load())/float64(b.N), "keycalls/op")
		})
	}
}
