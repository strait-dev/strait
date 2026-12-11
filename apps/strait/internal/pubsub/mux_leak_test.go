package pubsub

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// Not parallel: it counts the goroutines of the whole process.
//
//nolint:paralleltest,tparallel // checks for leaked goroutines across the process
func TestEVT270_AClosedPublisherLeavesNoGoroutine(t *testing.T) {
	server := miniredis.RunT(t)
	before := goleak.IgnoreCurrent()
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	publisher := NewRedisPublisher(client)
	// One subscription of each kind, one of them ended and one left open.
	ended, err := publisher.Subscribe(t.Context(), "apikey:leak")
	require.NoError(t, err)
	for _, channel := range []string{"run:leak", "uncovered:leak"} {
		_, err := publisher.Subscribe(t.Context(), channel)
		require.NoError(t, err)
	}
	ended.Close()

	require.NoError(t, publisher.Close()) // closes the client too

	goleak.VerifyNone(t, before)
}
