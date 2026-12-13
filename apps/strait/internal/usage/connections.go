package usage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/redisadapter"
)

// ConnectionLimiter caps the live worker streams of a project ("workers") and of an API key
// ("workers_per_key"). It is the only place that counts them. A reservation is a lease that
// the stream renews; a stream that dies without releasing frees its slot when the lease runs
// out. Existing streams are never evicted: this is a connect-time gate.
//
// With a Redis client the reservations are shared by every gateway. Without one they live in
// this process only, which is correct for a single gateway.
type ConnectionLimiter struct {
	limits *GatewayLimits
	rdb    redis.Cmdable

	mu sync.Mutex
	// leases is the local form of the Redis sets: each key's reservations and their expiry.
	leases map[string]map[string]time.Time
}

// NewConnectionLimiter returns the limiter. rdb may be nil.
func NewConnectionLimiter(limits *GatewayLimits, rdb redis.Cmdable) *ConnectionLimiter {
	return &ConnectionLimiter{limits: limits, rdb: rdb, leases: make(map[string]map[string]time.Time)}
}

const (
	// slotUnlimited is a limit that admits everything.
	slotUnlimited = -1
	// slotRefused answers for the set that had no room.
	slotRefused = -1
	// slotsPerScript bounds how long one script holds Redis.
	slotsPerScript = 500
)

// reserveScript adds or refreshes reservations in the set of the project and the set of the
// API key, as one step: a reservation is in both or in neither (specs/streamquota). Each key
// is a sorted set of reservation ids scored by expiry in unix milliseconds. ARGV is now,
// expiry, the limit of each set, and the ids. It returns two numbers per id: the live count of
// each set, or -1 for the set that was full.
//
//nolint:dupword // Lua closes nested blocks with one "end" after another.
var reserveScript = redis.NewScript(`
local sets = {KEYS[1], KEYS[2]}
local limits = {tonumber(ARGV[3]), tonumber(ARGV[4])}
for _, set in ipairs(sets) do
  redis.call('ZREMRANGEBYSCORE', set, '-inf', ARGV[1])
end
local reply = {}
for i = 5, #ARGV do
  local counts, full = {0, 0}, false
  for s, set in ipairs(sets) do
    counts[s] = redis.call('ZCARD', set)
    if not full and limits[s] >= 0 and counts[s] >= limits[s] and not redis.call('ZSCORE', set, ARGV[i]) then
      counts[s], full = -1, true
    end
  end
  if not full then
    for s, set in ipairs(sets) do
      redis.call('ZADD', set, ARGV[2], ARGV[i])
      counts[s] = redis.call('ZCARD', set)
    end
  end
  reply[#reply + 1] = counts[1]
  reply[#reply + 1] = counts[2]
end
for _, set in ipairs(sets) do
  redis.call('PEXPIREAT', set, ARGV[2])
end
return reply
`)

// slotSets is the project and API key some reservations count against.
type slotSets struct {
	projectID, apiKeyID string
}

func (s slotSets) keys() []string {
	project := "usage:connections:" + s.projectID
	if s.apiKeyID == "" {
		return []string{project}
	}
	return []string{project, project + ":key:" + s.apiKeyID}
}

// slotRequest asks for reservations of one project and API key.
type slotRequest struct {
	sets         slotSets
	project, key gatewayLimit
	ids          []string
	// refs says which renewal each id came from.
	refs        []int
	now, expiry time.Time
}

// slotCounts is how many live reservations each set holds, or slotRefused for a full one.
type slotCounts struct {
	project, key int64
}

func (r *slotRequest) maxima() [2]int64 {
	limits := [2]int64{slotUnlimited, slotUnlimited}
	for i, limit := range []gatewayLimit{r.project, r.key} {
		if !limit.unlimited {
			limits[i] = limit.enforced
		}
	}
	return limits
}

func (r *slotRequest) unlimited() bool { return r.project.unlimited && r.key.unlimited }

// ReserveConnection takes a slot of the project and of the API key for ref.ReservationID. A
// refused slot returns *OverLimitError. In enforce mode a Redis failure returns
// *DegradedError: a stream that cannot be counted is not admitted.
func (c *ConnectionLimiter) ReserveConnection(ctx context.Context, ref domain.WorkerConnectionRef, lease time.Duration) (domain.WorkerConnection, error) {
	project := c.limits.use(ctx, ref.ProjectID, 1)
	sets := slotSets{projectID: ref.ProjectID, apiKeyID: ref.APIKeyID}
	request := c.request(sets, *project.settings.Load(), []string{ref.ReservationID}, lease)
	if err := c.reserve(ctx, request); err != nil {
		c.limits.leave(project)
		return domain.WorkerConnection{}, err
	}
	return domain.WorkerConnection{
		Release: sync.OnceFunc(func() {
			c.release(context.WithoutCancel(ctx), sets, ref.ReservationID)
			c.limits.leave(project)
		}),
		MessagesPerSecond: project.messages.Load,
	}, nil
}

func (r *slotRequest) refusal(counts slotCounts) error {
	switch {
	case counts.project == slotRefused:
		return r.breach(LimitWorkers, r.project.enforced)
	case counts.key == slotRefused:
		return r.breach(LimitWorkersPerKey, r.key.enforced)
	}
	return nil
}

func (r *slotRequest) breach(kind LimitKey, limit int64) *OverLimitError {
	return &OverLimitError{ProjectID: r.sets.projectID, Kind: string(kind), Limit: limit, Used: limit}
}

// RenewConnections extends the leases of existing reservations in one pipelined call and
// returns one error per reservation, in order. A reservation that expired and cannot be taken
// again because a limit is full returns *OverLimitError. It reads no settings: the limits are
// the last known ones.
//
// Redis being away is no error: an outage closes no stream (specs/streamquota). It admits none
// either, so no limit is passed meanwhile.
func (c *ConnectionLimiter) RenewConnections(ctx context.Context, refs []domain.WorkerConnectionRef, lease time.Duration) []error {
	errs := make([]error, len(refs))
	requests := c.renewals(refs, lease)
	if len(requests) == 0 {
		return errs
	}
	for n, reply := range c.take(ctx, requests) {
		request := &requests[n]
		if reply.err != nil {
			c.limits.svc.logger.WarnContext(ctx, "worker connections could not be renewed; keeping the streams open", "streams", len(request.ids), "error", reply.err)
			continue
		}
		for at, i := range request.refs {
			errs[i] = request.refusal(reply.counts[at])
		}
	}
	return errs
}

func (c *ConnectionLimiter) request(sets slotSets, settings domain.GatewayLimitSettings, ids []string, lease time.Duration) slotRequest {
	now := c.limits.svc.now()
	request := slotRequest{
		sets: sets, ids: ids, now: now, expiry: now.Add(lease),
		project: c.limits.resolve(sets.projectID, LimitWorkers, settings.MaxWorkers),
		key:     gatewayLimit{unlimited: true},
	}
	if sets.apiKeyID != "" {
		request.key = c.limits.resolve(sets.projectID, LimitWorkersPerKey, settings.MaxWorkersPerKey)
	}
	return request
}

func (c *ConnectionLimiter) reserve(ctx context.Context, request slotRequest) error {
	if request.unlimited() {
		return nil
	}
	reply := c.take(ctx, []slotRequest{request})[0]
	if reply.err != nil {
		if c.limits.svc.Mode() == ModeEnforce {
			return degraded("reserve worker connection", reply.err)
		}
		c.limits.svc.logger.WarnContext(ctx, "worker connection check failed; allowing it in this enforcement mode", "error", reply.err)
		return nil
	}
	if refused := request.refusal(reply.counts[0]); refused != nil {
		return refused
	}
	if c.limits.svc.Mode() == ModeWarn {
		c.warnPast(&request, reply.counts[0])
	}
	return nil
}

// warnPast reports a limit that a warn-only reservation went past.
func (c *ConnectionLimiter) warnPast(request *slotRequest, counts slotCounts) {
	if !request.project.unlimited && counts.project > request.project.value {
		c.limits.svc.warn(request.breach(LimitWorkers, request.project.value))
	}
	if !request.key.unlimited && counts.key > request.key.value {
		c.limits.svc.warn(request.breach(LimitWorkersPerKey, request.key.value))
	}
}

// renewals groups the reservations that count against the same sets.
func (c *ConnectionLimiter) renewals(refs []domain.WorkerConnectionRef, lease time.Duration) []slotRequest {
	groups := make(map[slotSets][]int)
	for i, ref := range refs {
		sets := slotSets{projectID: ref.ProjectID, apiKeyID: ref.APIKeyID}
		groups[sets] = append(groups[sets], i)
	}
	var requests []slotRequest
	for sets, group := range groups {
		settings := c.limits.known(sets.projectID)
		for _, chunk := range lo.Chunk(group, slotsPerScript) {
			ids := lo.Map(chunk, func(i, _ int) string { return refs[i].ReservationID })
			request := c.request(sets, settings, ids, lease)
			request.refs = chunk
			if !request.unlimited() {
				requests = append(requests, request)
			}
		}
	}
	return requests
}

// slotReply is the answer to one slotRequest.
type slotReply struct {
	counts []slotCounts
	err    error
}

// take runs the requests in one round trip and answers each, in order.
func (c *ConnectionLimiter) take(ctx context.Context, requests []slotRequest) []slotReply {
	replies := make([]slotReply, len(requests))
	if c.rdb == nil {
		for i := range requests {
			replies[i].counts = c.takeLocal(&requests[i])
		}
		return replies
	}
	ctx = redisadapter.With(ctx, redisadapter.ConnectionLimit)
	pipe := c.rdb.Pipeline()
	commands := make([]*redis.Cmd, len(requests))
	for i := range requests {
		r := &requests[i]
		maxima := r.maxima()
		args := make([]any, 0, 4+len(r.ids))
		args = append(args, r.now.UnixMilli(), r.expiry.UnixMilli(), maxima[0], maxima[1])
		// The script body is sent each time: a pipeline cannot fall back when the server has
		// not cached it.
		commands[i] = reserveScript.Eval(ctx, pipe, r.sets.keys(), append(args, lo.ToAnySlice(r.ids)...)...)
	}
	// Each reply carries its own error, so the pipeline error adds nothing.
	_, _ = pipe.Exec(ctx)
	for i := range requests {
		replies[i].counts, replies[i].err = parseSlots(commands[i], len(requests[i].ids))
	}
	return replies
}

func parseSlots(command *redis.Cmd, ids int) ([]slotCounts, error) {
	numbers, err := command.Int64Slice()
	if err != nil {
		return nil, fmt.Errorf("redis reserve: %w", err)
	}
	if len(numbers) != 2*ids {
		return nil, fmt.Errorf("redis reserve: %d numbers for %d reservations", len(numbers), ids)
	}
	return lo.Map(lo.Chunk(numbers, 2), func(pair []int64, _ int) slotCounts {
		return slotCounts{project: pair[0], key: pair[1]}
	}), nil
}

// takeLocal is reserveScript over the local sets.
func (c *ConnectionLimiter) takeLocal(r *slotRequest) []slotCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys, maxima := r.sets.keys(), r.maxima()
	for _, key := range keys {
		for id, expiry := range c.leases[key] {
			if !expiry.After(r.now) {
				c.dropLocal(key, id)
			}
		}
	}
	replies := make([]slotCounts, len(r.ids))
	for i, id := range r.ids {
		replies[i] = c.takeOneLocal(keys, maxima, id, r.expiry)
	}
	return replies
}

func (c *ConnectionLimiter) takeOneLocal(keys []string, maxima [2]int64, id string, expiry time.Time) slotCounts {
	for i, key := range keys {
		if _, held := c.leases[key][id]; !held && maxima[i] >= 0 && int64(len(c.leases[key])) >= maxima[i] {
			if i == 0 {
				return slotCounts{project: slotRefused}
			}
			return slotCounts{key: slotRefused}
		}
	}
	var counts [2]int64
	for i, key := range keys {
		if c.leases[key] == nil {
			c.leases[key] = make(map[string]time.Time)
		}
		c.leases[key][id] = expiry
		counts[i] = int64(len(c.leases[key]))
	}
	return slotCounts{project: counts[0], key: counts[1]}
}

func (c *ConnectionLimiter) dropLocal(key, id string) {
	delete(c.leases[key], id)
	if len(c.leases[key]) == 0 {
		delete(c.leases, key)
	}
}

func (c *ConnectionLimiter) release(ctx context.Context, sets slotSets, id string) {
	if c.rdb == nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, key := range sets.keys() {
			c.dropLocal(key, id)
		}
		return
	}
	ctx = redisadapter.With(ctx, redisadapter.ConnectionLimit)
	_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, key := range sets.keys() {
			pipe.ZRem(ctx, key, id)
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		// The lease expires on its own, so a failed release only holds the slot a little longer.
		c.limits.svc.logger.WarnContext(ctx, "release worker connection failed", "project_id", sets.projectID, "error", err)
	}
}
