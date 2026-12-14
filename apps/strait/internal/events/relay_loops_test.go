package events

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// brokenStore panics in every transaction.
type brokenStore struct {
	Store

	passes atomic.Int64
}

func (s *brokenStore) InTx(context.Context, func(Store) error) error {
	s.passes.Add(1)
	panic("driver bug")
}

func TestDUR395_ARelayLoopBesideThePublisherSurvivesAPanic(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broken := &brokenStore{}
		relay, err := NewRelay(Config{
			Store:  broken,
			Dial:   func(context.Context) (Listener, error) { return nil, errors.New("no database") },
			Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 3*monitorInterval+time.Second)
		defer cancel()

		require.NoError(t, relay.Run(ctx), "a stop is no failure")
		assert.Equal(t, int64(3), broken.passes.Load(), "each pass of the monitor ran, after the one that panicked too")
	})
}

func TestDUR395_APanicOfTheRelayReachesItsCaller(t *testing.T) {
	t.Parallel()
	// synctest fails if a loop is still running when the bubble ends.
	synctest.Test(t, func(t *testing.T) {
		relay, err := NewRelay(Config{
			Store:  &brokenStore{},
			Dial:   func(context.Context) (Listener, error) { panic("dial bug") },
			Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)
		assert.PanicsWithValue(t, "dial bug", func() { _ = relay.Run(t.Context()) })
	})
}
