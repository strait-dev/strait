package webhook

import (
	"context"
	"testing"
	"time"

	"strait/internal/redisadapter"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
)

// The breaker's Redis calls count against the adapter breaker of its own use, so
// they get that use's short deadline and are skipped while Redis is silent.
func TestEVT130_BreakerNamesItsRedisUse(t *testing.T) {
	t.Parallel()
	t.Run("EVT-130 an unreachable Redis opens the adapter breaker of the webhook use", func(t *testing.T) {
		t.Parallel()
		adapter := redisadapter.New(redisadapter.Config{Failures: 1, Cooldown: time.Hour})
		client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = client.Close() })
		client.AddHook(adapter)
		breaker := NewRedisWebhookCircuitBreaker(client, true, WithWebhookCircuitBreakerThreshold(1))

		breaker.RecordFailure(context.Background(), "https://example.com/hook")

		assert.Equal(t, redisadapter.StateOpen, adapter.State(redisadapter.WebhookBreaker))
		assert.Equal(t, redisadapter.StateClosed, adapter.State(redisadapter.SensitiveRateLimit),
			"calls of other deadlines are not affected")
	})
}
