package main

import (
	"context"
	"os"
	"regexp"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	straitcache "strait/internal/cache"
	"strait/internal/config"
	"strait/internal/events"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every strongly consistent cache is repaired through the outbox: each of its
// source tables publishes on one of its topics, and the relay turns each topic
// into an invalidation of a namespace the policy covers.
func TestStrongCachePoliciesHaveOutboxInvalidation(t *testing.T) {
	migration, err := os.ReadFile("../../migrations/000011_events_outbox.up.sql")
	require.NoError(t, err)
	invalidated := events.InvalidatedNamespaces()

	for _, policy := range straitcache.StrongNamespacePolicies {
		t.Run("EVT-037 "+policy.Namespace, func(t *testing.T) {
			require.NotEmpty(t, policy.OutboxTopics)
			namespaces := make([]string, 0, len(policy.OutboxTopics))
			for _, topic := range policy.OutboxTopics {
				namespace, ok := invalidated[topic]
				require.True(t, ok, "the relay does not handle %s", topic)
				namespaces = append(namespaces, namespace)
			}
			assert.True(t, slices.Contains(namespaces, policy.Namespace),
				"no topic invalidates %s", policy.Namespace)

			for _, table := range policy.Tables {
				for _, change := range []string{"INSERT", "UPDATE", "DELETE"} {
					trigger := regexp.MustCompile(`AFTER ` + change + ` ON ` + table + `\n`)
					assert.True(t, trigger.Match(migration), "%s has no %s capture trigger", table, change)
				}
			}
		})
	}
}

// A sink that is not configured must not be wired as a typed nil, which the
// relay would call.
func TestOutboxRelayWiringWithoutOptionalSinks(t *testing.T) {
	relay, err := newOutboxRelay(workerRuntimeDeps{
		config: &config.Config{DatabaseURL: "postgres://localhost/strait", Mode: "worker"},
	})
	require.NoError(t, err)
	require.NotNil(t, relay)
	require.NoError(t, relay.ExportPending(t.Context()), "no analytics store means nothing to export")
}

func TestListenURL(t *testing.T) {
	pooled, direct := "postgres://pooler/strait", "postgres://postgres/strait"
	t.Run("EVT-024 the direct connection is used when there is one", func(t *testing.T) {
		assert.Equal(t, direct, listenURL(&config.Config{DatabaseURL: pooled, DatabaseDirectURL: direct}))
	})
	t.Run("EVT-024 without a pooler the database URL is direct", func(t *testing.T) {
		assert.Equal(t, direct, listenURL(&config.Config{DatabaseURL: direct}))
	})
}

func TestForwardWakes(t *testing.T) {
	t.Run("EVT-135 every wake reaches the worker until shutdown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		wakes := make(chan struct{})
		var woken atomic.Int32
		var running conc.WaitGroup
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
	got := barrierTTLs(&config.Config{PermissionCacheTTL: 5 * time.Minute, APIKeyCacheTTL: 30 * time.Second})
	assert.Equal(t, map[string]time.Duration{"permission": 10 * time.Minute, "authn_keys": time.Minute}, got)

	got = barrierTTLs(&config.Config{})
	assert.GreaterOrEqual(t, got["permission"], time.Minute)
	assert.GreaterOrEqual(t, got["authn_keys"], time.Minute)
}
