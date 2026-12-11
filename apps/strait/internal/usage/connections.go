package usage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/domain"
	"strait/internal/redisadapter"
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
	held, refused := c.judge(projectID, limit, used, granted, err)
	if refused != nil {
		return nil, refused
	}
	if !held {
		return func() {}, nil
	}
	return func() { c.release(context.WithoutCancel(ctx), projectID, reservationID) }, nil
}

// RenewConnections extends the leases of existing reservations in one pipelined call and
// returns one error per reservation, in order. A reservation that expired and cannot be
// taken again because its project is full returns *OverLimitError.
func (c *ConnectionLimiter) RenewConnections(ctx context.Context, refs []domain.WorkerConnectionRef, lease time.Duration) []error {
	errs := make([]error, len(refs))
	if c.svc.Mode() == ModeDisabled {
		return errs
	}
	type renewal struct {
		index int
		limit int64
		reply *redis.Cmd
	}
	var renewals []renewal
	var pipe redis.Pipeliner
	if c.rdb != nil {
		pipe = c.rdb.Pipeline()
	}
	for i, ref := range refs {
		limit, ok := c.svc.Limit(ref.ProjectID, LimitWorkers)
		if !ok {
			continue
		}
		// Reserving an id that is already held refreshes its lease and takes no extra slot.
		now := c.svc.now()
		expiry := now.Add(lease)
		if pipe == nil {
			used, granted, err := c.reserveLocal(ref.ProjectID, ref.ReservationID, now, expiry, limit)
			_, errs[i] = c.judge(ref.ProjectID, limit, used, granted, err)
			continue
		}
		// The script body is sent each time: a pipeline cannot fall back when the
		// server has not cached it.
		reply := reserveScript.Eval(ctx, pipe, []string{connectionKey(ref.ProjectID)},
			now.UnixMilli(), expiry.UnixMilli(), limit, ref.ReservationID)
		renewals = append(renewals, renewal{index: i, limit: limit, reply: reply})
	}
	if len(renewals) == 0 {
		return errs
	}
	// Each reply carries its own error, so the pipeline error adds nothing.
	_, _ = pipe.Exec(redisadapter.With(ctx, redisadapter.ConnectionLimit)) //nolint:nilaway // renewals are collected only while pipe is non-nil
	for _, r := range renewals {
		used, err := r.reply.Int64()
		if err != nil {
			err = fmt.Errorf("redis reserve: %w", err)
		}
		granted := used >= 0
		if !granted {
			used = r.limit
		}
		_, errs[r.index] = c.judge(refs[r.index].ProjectID, r.limit, used, granted, err)
	}
	return errs
}

// judge turns the outcome of a reservation into whether a slot is held and what the caller
// is refused with. Warn mode refuses nothing: it logs the failed check or the breach.
func (c *ConnectionLimiter) judge(projectID string, limit, used int64, granted bool, err error) (held bool, refused error) {
	warnOnly := c.svc.Mode() == ModeWarn
	switch {
	case err != nil && warnOnly:
		c.svc.logger.Warn("worker connection check failed, allowing in warn mode", "error", err)
		return false, nil
	case err != nil:
		return false, degraded("reserve worker connection", err)
	case granted:
		return true, nil
	}
	breach := &OverLimitError{ProjectID: projectID, Kind: string(LimitWorkers), Limit: limit, Used: used}
	if warnOnly {
		c.svc.warn(breach)
		return false, nil
	}
	return false, breach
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

func (c *ConnectionLimiter) reserveLocal(projectID, id string, now, expiry time.Time, limit int64) (count int64, reserved bool, err error) {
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
