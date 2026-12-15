package pubsub

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/leonardomso/tick"
	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// RedisPoolOptions bounds the go-redis connection pool and per-op timeouts.
// Zero or negative values fall through to go-redis defaults; in practice
// callers should always pass explicit values (see config.Config).
type RedisPoolOptions struct {
	PoolSize        int
	MinIdleConns    int
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ConnMaxLifetime time.Duration
}

func (p RedisPoolOptions) applyToClient(o *redis.Options) {
	if p.PoolSize > 0 {
		o.PoolSize = p.PoolSize
	}
	if p.MinIdleConns > 0 {
		o.MinIdleConns = p.MinIdleConns
	}
	if p.ReadTimeout > 0 {
		o.ReadTimeout = p.ReadTimeout
	}
	if p.WriteTimeout > 0 {
		o.WriteTimeout = p.WriteTimeout
	}
	if p.ConnMaxLifetime > 0 {
		o.ConnMaxLifetime = p.ConnMaxLifetime
	}
}

func (p RedisPoolOptions) applyToFailover(o *redis.FailoverOptions) {
	if p.PoolSize > 0 {
		o.PoolSize = p.PoolSize
	}
	if p.MinIdleConns > 0 {
		o.MinIdleConns = p.MinIdleConns
	}
	if p.ReadTimeout > 0 {
		o.ReadTimeout = p.ReadTimeout
	}
	if p.WriteTimeout > 0 {
		o.WriteTimeout = p.WriteTimeout
	}
	if p.ConnMaxLifetime > 0 {
		o.ConnMaxLifetime = p.ConnMaxLifetime
	}
}

// NewRedisClient creates a Redis client, using Sentinel failover when
// configured. Pool sizing and per-op timeouts are sourced from pool. A context
// deadline bounds the socket read and write of a command, which is what lets
// redisadapter hold a call to tens of milliseconds.
func NewRedisClient(redisURL, sentinelMaster string, sentinelAddrs []string, pool RedisPoolOptions) (*redis.Client, error) {
	if sentinelMaster != "" && len(sentinelAddrs) > 0 {
		opts := &redis.FailoverOptions{
			MasterName:    sentinelMaster,
			SentinelAddrs: sentinelAddrs,
		}
		if redisURL != "" {
			parsedOpts, err := redis.ParseURL(redisURL)
			if err != nil {
				return nil, fmt.Errorf("parse redis sentinel url: %w", err)
			}
			opts.Password = parsedOpts.Password
			opts.DB = parsedOpts.DB
			opts.TLSConfig = parsedOpts.TLSConfig
		}
		pool.applyToFailover(opts)
		opts.ContextTimeoutEnabled = true

		return redis.NewFailoverClient(opts), nil
	}

	if redisURL == "" {
		return nil, errors.New("REDIS_URL is required unless REDIS_SENTINEL_MASTER and REDIS_SENTINEL_ADDRS are configured")
	}

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	pool.applyToClient(opts)
	opts.ContextTimeoutEnabled = true

	return redis.NewClient(opts), nil
}

// isControlChannel reports whether channel carries a revocation, disconnect or
// cache invalidation signal rather than realtime data.
func isControlChannel(channel string) bool {
	return matchesAny(controlPatterns, channel)
}

func publishUse(ctx context.Context, channel string) redisadapter.Use {
	if isControlChannel(channel) {
		return redisadapter.ControlPublish
	}
	return realtimeUse(ctx)
}

func realtimeUse(ctx context.Context) redisadapter.Use {
	if ctx.Value(backgroundKey{}) != nil {
		return redisadapter.BackgroundPublish
	}
	return redisadapter.Publish
}

type backgroundKey struct{}

// InBackground marks the publishes made with the returned context as ones no request waits for.
// They get the guarded Redis deadline, not the short one that protects a request.
func InBackground(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

type RedisPublisher struct {
	client *redis.Client
	mux    *mux
}

var _ Publisher = (*RedisPublisher)(nil)

// RedisOption adjusts a RedisPublisher.
type RedisOption func(*redisOptions)

type redisOptions struct {
	healthInterval time.Duration
	taskHook       *tick.Hook
}

// WithTaskHook reports the failures of the subscription loops to hook. Without it they
// are only logged.
func WithTaskHook(hook *tick.Hook) RedisOption {
	return func(o *redisOptions) { o.taskHook = hook }
}

// WithHealthInterval sets how long a subscription connection may be quiet
// before it is pinged, and again before it is replaced.
func WithHealthInterval(d time.Duration) RedisOption {
	return func(o *redisOptions) { o.healthInterval = d }
}

// NewRedisPublisher creates a new Redis-backed event publisher. Close it to end
// its subscriptions.
func NewRedisPublisher(client *redis.Client, opts ...RedisOption) *RedisPublisher {
	o := redisOptions{healthInterval: defaultHealthInterval}
	for _, opt := range opts {
		opt(&o)
	}
	return &RedisPublisher{client: client, mux: newMux(client, o)}
}

func (r *RedisPublisher) Publish(ctx context.Context, channel string, data []byte) error {
	return r.client.Publish(redisadapter.With(ctx, publishUse(ctx, channel)), channel, data).Err()
}

func (r *RedisPublisher) PublishBatch(ctx context.Context, messages []PubSubMessage) error {
	if len(messages) == 0 {
		return nil
	}
	if len(messages) == 1 {
		return r.Publish(ctx, messages[0].Channel, messages[0].Data)
	}

	use := realtimeUse(ctx)
	pipe := r.client.Pipeline()
	for _, msg := range messages {
		if isControlChannel(msg.Channel) {
			use = redisadapter.ControlPublish
		}
		pipe.Publish(ctx, msg.Channel, msg.Data)
	}
	_, err := pipe.Exec(redisadapter.With(ctx, use))
	return err
}

// Subscribe delivers the messages of channel over the node's shared
// connections. It returns once Redis has confirmed the subscription that carries
// the channel, and fails when it cannot. The subscription stays open across
// reconnects; watch Reconnected to learn that messages may have been lost.
func (r *RedisPublisher) Subscribe(ctx context.Context, channel string) (*Subscription, error) {
	return r.mux.subscribe(ctx, channel)
}

// Ping checks Redis connectivity.
func (r *RedisPublisher) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

func (r *RedisPublisher) Close() error {
	r.mux.close()
	return r.client.Close()
}
