package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// DUR-302: Serve is what the process waits on before it closes the database and
// Redis, so it must not return while a loop it started is still running.
func TestDUR302_ServeReturnsOnlyAfterItsLoopsEnd(t *testing.T) {
	t.Parallel()

	t.Run("DUR-302 a loop still running holds Serve open after the context ends", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig()
		cfg.GRPCAllowPlaintext = true
		srv, err := NewServer(cfg, nil, noopPub{})
		require.NoError(t, err)

		entered := make(chan struct{})
		release := make(chan struct{})
		srv.background = []func(context.Context){func(ctx context.Context) {
			close(entered)
			<-ctx.Done()
			<-release // a database call that outlives the signal
		}}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		served := make(chan error, 1)
		go func() { served <- srv.Serve(ctx) }()

		<-entered
		cancel()

		select {
		case err := <-served:
			t.Fatalf("Serve returned (%v) while a background loop was still running", err)
		case <-time.After(300 * time.Millisecond):
		}

		close(release)
		select {
		case err := <-served:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Serve did not return after the loop ended")
		}
	})

	t.Run("DUR-302 the loops end when Serve fails on its own", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig()
		cfg.GRPCBindAddr = "256.256.256.256"
		cfg.GRPCAllowPlaintext = true
		srv, err := NewServer(cfg, nil, noopPub{})
		require.NoError(t, err)

		started := make(chan struct{}, 1)
		srv.background = []func(context.Context){func(ctx context.Context) {
			started <- struct{}{}
			<-ctx.Done()
		}}

		err = srv.Serve(context.Background())
		require.Error(t, err)
		select {
		case <-started:
			t.Fatal("a loop started although the listener failed")
		default:
		}
	})
}
