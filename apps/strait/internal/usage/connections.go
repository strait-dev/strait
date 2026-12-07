package usage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"strait/internal/redisadapter"

	"github.com/redis/go-redis/v9"
)

// ConnectionLimiter caps live worker connections per project by the "workers" limit. A
// reservation is a lease that the connection renews; a connection that dies without
// releasing frees its slot when the lease runs out. Existing connections are never
// evicted: this is a connect-time gate.
//
// With a Redis client the reservations are shared by every API process. Without one they
// live in this process only, which is correct for a single API process.
type ConnectionLimiter struct {
	svc *Service
	rdb redis.Cmdable

	mu     sync.Mutex
	leases map[string]map[string]time.Time
}

// NewConnectionLimiter returns the limiter. rdb may be nil.
func NewConnectionLimiter(svc *Service, rdb redis.Cmdable) *ConnectionLimiter {
	return &ConnectionLimiter{svc: svc, rdb: rdb, leases: make(map[string]map[string]time.Time)}
}

// reserveScript adds or refreshes a reservation unless the set is full. KEYS[1] is the
// project's sorted set of reservation ids scored by expiry in unix milliseconds. ARGV is
// now, expiry, limit, reservation id. It returns the live count after the change, or -1
// when the slot was refused.
var reserveScript = redis.NewScript(`
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
local present = redis.call('ZSCORE', KEYS[1], ARGV[4])
if not present and redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then
  return -1
end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[4])
redis.call('PEXPIREAT', KEYS[1], ARGV[2])
return redis.call('ZCARD', KEYS[1])
`)

func connectionKey(projectID string) string { return "usage:connections:" + projectID }

// ReserveConnection takes a slot for reservationID. It returns the function that frees it.
// A project with no "workers" limit gets a no-op release. A refused slot returns
// *OverLimitError, and a Redis failure returns *DegradedError (a hard limit fails closed).
func (c *ConnectionLimiter) ReserveConnection(ctx context.Context, projectID, reservationID string, lease time.Duration) (func(), error) {
	if c.svc.Mode() == ModeDisabled {
		return func() {}, nil
	}
	limit, ok := c.svc.Limit(projectID, LimitWorkers)
	if !ok {
		return func() {}, nil
	}
	used, granted, err := c.reserve(ctx, projectID, reservationID, lease, limit)
	if err != nil {
		if c.svc.Mode() == ModeWarn {
			c.svc.logger.Warn("worker connection check failed, allowing in warn mode", "error", err)
			return func() {}, nil
		}
		return nil, degraded("reserve worker connection", err)
	}
	if !granted {
		breach := &OverLimitError{ProjectID: projectID, Kind: string(LimitWorkers), Limit: limit, Used: used}
		if c.svc.Mode() == ModeWarn {
			c.svc.warn(breach)
			return func() {}, nil
		}
		return nil, breach
	}
	return func() { c.release(context.WithoutCancel(ctx), projectID, reservationID) }, nil
}

// RenewConnection extends the lease of an existing reservation. A reservation that expired
// and cannot be taken again because the project is full returns *OverLimitError.
func (c *ConnectionLimiter) RenewConnection(ctx context.Context, projectID, reservationID string, lease time.Duration) error {
	// Reserving an id that is already held refreshes its lease and takes no extra slot.
	_, err := c.ReserveConnection(ctx, projectID, reservationID, lease)
	return err
}

func (c *ConnectionLimiter) reserve(ctx context.Context, projectID, id string, lease time.Duration, limit int64) (used int64, granted bool, err error) {
	now := c.svc.now()
	expiry := now.Add(lease)
	if c.rdb == nil {
		return c.reserveLocal(projectID, id, now, expiry, limit)
	}
	res, err := reserveScript.Run(redisadapter.With(ctx, redisadapter.ConnectionLimit), c.rdb, []string{connectionKey(projectID)},
		now.UnixMilli(), expiry.UnixMilli(), limit, id).Int64()
	if err != nil {
		return 0, false, fmt.Errorf("redis reserve: %w", err)
	}
	if res < 0 {
		return limit, false, nil
	}
	return res, true, nil
}

func (c *ConnectionLimiter) reserveLocal(projectID, id string, now, expiry time.Time, limit int64) (int64, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	set := c.leases[projectID]
	if set == nil {
		set = make(map[string]time.Time)
		c.leases[projectID] = set
	}
	for k, exp := range set {
		if !exp.After(now) {
			delete(set, k)
		}
	}
	if _, present := set[id]; !present && int64(len(set)) >= limit {
		return int64(len(set)), false, nil
	}
	set[id] = expiry
	return int64(len(set)), true, nil
}

func (c *ConnectionLimiter) release(ctx context.Context, projectID, id string) {
	if c.rdb == nil {
		c.mu.Lock()
		delete(c.leases[projectID], id)
		c.mu.Unlock()
		return
	}
	if err := c.rdb.ZRem(redisadapter.With(ctx, redisadapter.ConnectionLimit), connectionKey(projectID), id).Err(); err != nil && !errors.Is(err, redis.Nil) {
		// The lease expires on its own, so a failed release only holds the slot a little longer.
		c.svc.logger.Warn("release worker connection failed", "project_id", projectID, "error", err)
	}
}
