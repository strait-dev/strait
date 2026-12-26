package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDispatchSecretsUsesExecutorCacheAcrossContexts(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	store := &mockExecutorStore{
		listSecretsFn: func(_ context.Context, _, _ string) ([]domain.JobSecret, error) {
			calls.Add(1)
			return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("secret"))}}, nil
		},
	}
	exec := NewExecutor(ExecutorConfig{JWTSigningKey: testRunTokenKey, Store: store})
	job := &domain.Job{ID: "job-1", ProjectID: "project-1", EnvironmentID: "env-1"}

	first, err := exec.dispatchSecrets(context.Background(), job)
	require.NoError(t, err)
	second, err := exec.dispatchSecrets(context.Background(), job)
	require.NoError(t, err)

	require.Equal(t, int64(1), calls.Load())
	require.Equal(t, first, second)

	second[0].Value = domain.NewSecretValue([]byte("mutated"))
	third, err := exec.dispatchSecrets(context.Background(), job)
	require.NoError(t, err)
	require.Equal(t, "secret", string(third[0].Value.Reveal()))
}

func TestExecutorMetadataCacheSingleflightsConcurrentMisses(t *testing.T) {
	t.Parallel()

	cache := newExecutorMetadataCache(5*time.Second, cloneJobSecrets)
	var calls atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for range 32 {
		wg.Go(func() {
			got, err := cache.Load(context.Background(), "secrets:job-1:env-1", func(context.Context) ([]domain.JobSecret, error) {
				calls.Add(1)
				time.Sleep(10 * time.Millisecond)
				return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("secret"))}}, nil
			})
			if err != nil {
				errCh <- err
				return
			}
			if len(got) != 1 {
				errCh <- context.Canceled
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	require.Equal(t, int64(1), calls.Load())
}

func TestExecutorMetadataCacheExpires(t *testing.T) {
	t.Parallel()

	cache := newExecutorMetadataCache(10*time.Millisecond, cloneJobSecrets)
	var calls atomic.Int64
	load := func(context.Context) ([]domain.JobSecret, error) {
		calls.Add(1)
		return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("secret"))}}, nil
	}

	_, err := cache.Load(context.Background(), "secrets:job-1:env-1", load)
	require.NoError(t, err)
	time.Sleep(20 * time.Millisecond)
	_, err = cache.Load(context.Background(), "secrets:job-1:env-1", load)
	require.NoError(t, err)

	require.Equal(t, int64(2), calls.Load())
}

func TestExecutorMetadataCacheLoadOutlivesACallerThatGivesUp(t *testing.T) {
	t.Parallel()

	t.Run("DUR-430 a caller that gives up does not fail the dispatch that shares its load", func(t *testing.T) {
		t.Parallel()
		cache := newExecutorMetadataCache(time.Minute, cloneJobSecrets)
		started := make(chan struct{})
		ctx, giveUp := context.WithCancel(t.Context())
		defer giveUp()
		var wg sync.WaitGroup
		var firstErr, secondErr error
		var second []domain.JobSecret
		wg.Go(func() {
			_, firstErr = cache.Load(ctx, "secrets:job-1:env-1", func(ctx context.Context) ([]domain.JobSecret, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			})
		})
		<-started
		wg.Go(func() {
			second, secondErr = cache.Load(t.Context(), "secrets:job-1:env-1", func(context.Context) ([]domain.JobSecret, error) {
				return []domain.JobSecret{{SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("secret"))}}, nil
			})
		})
		time.Sleep(50 * time.Millisecond) // the second caller waits on the first one's load
		giveUp()
		wg.Wait()

		require.ErrorIs(t, firstErr, context.Canceled)
		require.NoError(t, secondErr)
		require.Len(t, second, 1)
		require.Equal(t, "secret", string(second[0].Value.Reveal()))
	})
}
