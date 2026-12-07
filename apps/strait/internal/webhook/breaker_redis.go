package webhook

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/redisadapter"

	"github.com/redis/go-redis/v9"
)

// The breaker's whole use of Redis: one flag per open endpoint, expiring with
// the open period. Every command names the use, which sets its deadline and lets
// the shared Redis adapter skip it while Redis is not answering.

const (
	webhookCircuitOpenPrefix = "webhook:circuit:open:"
	// webhookCircuitStoreTimeout bounds a call made between a claim and its
	// deliveries.
	webhookCircuitStoreTimeout = 250 * time.Millisecond
)

type sharedCircuitStore interface {
	// openTTLs returns how long each key stays open, zero for a key that is not.
	openTTLs(ctx context.Context, keys []string) ([]time.Duration, error)
	setOpen(ctx context.Context, key string, ttl time.Duration) error
	clearOpen(ctx context.Context, key string) error
}

type redisCircuitStore struct {
	client *redis.Client
}

func (s redisCircuitStore) openTTLs(ctx context.Context, keys []string) ([]time.Duration, error) {
	ctx = redisadapter.With(ctx, redisadapter.WebhookBreaker)
	pipe := s.client.Pipeline()
	commands := make([]*redis.DurationCmd, len(keys))
	for i, key := range keys {
		commands[i] = pipe.PTTL(ctx, key)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("read open webhook circuits: %w", err)
	}
	ttls := make([]time.Duration, len(keys))
	for i, command := range commands {
		// A missing key answers with a negative duration.
		ttls[i] = max(command.Val(), 0)
	}
	return ttls, nil
}

func (s redisCircuitStore) setOpen(ctx context.Context, key string, ttl time.Duration) error {
	ctx = redisadapter.With(ctx, redisadapter.WebhookBreaker)
	if err := s.client.Set(ctx, key, "1", ttl).Err(); err != nil {
		return fmt.Errorf("share open webhook circuit: %w", err)
	}
	return nil
}

func (s redisCircuitStore) clearOpen(ctx context.Context, key string) error {
	ctx = redisadapter.With(ctx, redisadapter.WebhookBreaker)
	if err := s.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("clear shared webhook circuit: %w", err)
	}
	return nil
}

// openKey hashes the endpoint so a URL carrying a token never reaches Redis.
func openKey(url string) string {
	return webhookCircuitOpenPrefix + hashURL(url)
}
