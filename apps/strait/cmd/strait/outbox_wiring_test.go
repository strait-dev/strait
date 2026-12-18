package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/testutil/tasks"
)

// A sink that is not configured must not be wired as a typed nil, which the
// relay would call.
func TestOutboxRelayWiringWithoutOptionalSinks(t *testing.T) {
	t.Parallel()

	relay, err := newOutboxRelay(workerRuntimeDeps{
		config: &config.Config{DatabaseURL: "postgres://localhost/strait", Mode: config.ModeEngine},
	})
	require.NoError(t, err)
	require.NotNil(t, relay)
	require.NoError(t, relay.ExportPending(t.Context()), "no analytics store means nothing to export")
}

// EVT-069: the exporter of a process that starts while ClickHouse is down keeps its
// client, or the process would export nothing until a restart.
func TestConnectClickHouse(t *testing.T) {
	t.Parallel()

	down := &config.Config{ClickHouseEnabled: true, ClickHouseURL: "clickhouse://127.0.0.1:1", ClickHouseExportEnabled: true}
	client, ready := connectClickHouse(t.Context(), down)
	require.NotNil(t, client)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	assert.False(t, ready, "reads must not go to a server that is down")

	client, ready = connectClickHouse(t.Context(), &config.Config{})
	assert.Nil(t, client, "ClickHouse is off")
	assert.False(t, ready)
}

func TestSessionURL(t *testing.T) {
	t.Parallel()

	pooled, direct := "postgres://pooler/strait", "postgres://postgres/strait"
	t.Run("EVT-024 DB-164 the direct connection is used when there is one", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, direct, sessionURL(&config.Config{DatabaseURL: pooled, DatabaseDirectURL: direct}))
	})
	t.Run("EVT-024 without a pooler the database URL is direct", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, direct, sessionURL(&config.Config{DatabaseURL: direct}))
	})
}

func TestForwardWakes(t *testing.T) {
	t.Parallel()

	t.Run("EVT-135 every wake reaches the worker until shutdown", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		wakes := make(chan struct{})
		var woken atomic.Int32
		running := tasks.New(t)
		running.Go(func() { forwardWakes(ctx, wakes, func() { woken.Add(1) }) })

		wakes <- struct{}{}
		wakes <- struct{}{}
		cancel()
		running.Wait()

		assert.Equal(t, int32(2), woken.Load())
	})
}

// FAILOPEN-RELAY-6: the namespaces the relay writes barriers for are the ones
// whose staleness is access, each with a barrier that outlives its tier's entries.
func TestBarrierTTLs(t *testing.T) {
	t.Parallel()

	got := barrierTTLs(&config.Config{PermissionCacheTTL: 5 * time.Minute, APIKeyCacheTTL: 30 * time.Second})
	assert.Equal(t, map[string]time.Duration{"permission": 10 * time.Minute, "authn_keys": time.Minute}, got)

	got = barrierTTLs(&config.Config{})
	assert.GreaterOrEqual(t, got["permission"], time.Minute)
	assert.GreaterOrEqual(t, got["authn_keys"], time.Minute)
}
