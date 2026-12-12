package cache

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

const (
	// projectClearBatch is how many keys one command of a clearing removes or
	// looks at.
	projectClearBatch = 1000
	// projectClearDelete is how many entries one script removes: Redis answers
	// nobody else while it runs.
	projectClearDelete = 100
)

// ProjectEntries removes the shared entries of a whole project from one
// namespace, whose keys are the project, a zero byte and the rest. Every process
// that clears a project uses it: the API server that changed a role, and the
// outbox relay, which repairs the change of a server that died before it did.
//
// A server that read a value before a change may store it after the clearing. The
// clearing writes the project's barrier first, and Index looks for it after the
// entry is stored and indexed. So either the clearing finds that entry, or the
// server is told to take it back.
type ProjectEntries struct {
	client    redis.Cmdable
	namespace string
	// barrierTTL is how long a project's barrier lives: longer than an entry, and
	// than a request can take to store what it read.
	barrierTTL time.Duration

	mu sync.Mutex
	// stopped are the projects whose scan ran out of time.
	stopped map[string]stoppedScan
}

// stoppedScan is where a scan goes on. While the project's barrier lives no entry
// is added behind it, so the keys it passed need no second look.
type stoppedScan struct {
	cursor uint64
	until  time.Time
}

// NewProjectEntries returns the entries of namespace, or nil without a client.
func NewProjectEntries(client redis.Cmdable, namespace string, barrierTTL time.Duration) *ProjectEntries {
	if !redisClientReady(client) {
		return nil
	}
	return &ProjectEntries{
		client:     client,
		namespace:  namespace,
		barrierTTL: barrierTTL,
		stopped:    make(map[string]stoppedScan),
	}
}

// Index records a stored entry under its project and reports whether the entry
// may stay. It may not when the project was cleared meanwhile, or when that
// cannot be told. The one pipeline keeps the order a clearing relies on.
func (p *ProjectEntries) Index(ctx context.Context, projectID, key string) bool {
	if p == nil || projectID == "" || key == "" {
		return true
	}
	ctx = redisadapter.With(ctx, redisadapter.CacheIndex)
	var barred *redis.IntCmd
	_, err := p.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SAdd(ctx, p.indexKey(projectID), key)
		barred = pipe.Exists(ctx, p.barrierKey(projectID))
		return nil
	})
	return err == nil && barred.Val() == 0
}

// Unindex forgets an entry that is gone.
func (p *ProjectEntries) Unindex(ctx context.Context, projectID, key string) {
	if p == nil || projectID == "" || key == "" {
		return
	}
	_ = p.client.SRem(redisadapter.With(ctx, redisadapter.Cache), p.indexKey(projectID), key).Err()
}

// ClearProject removes the project's entries and keeps an older value from being
// stored after it.
func (p *ProjectEntries) ClearProject(ctx context.Context, projectID string) error {
	return p.ClearProjectKeys(ctx, projectID, nil)
}

// ClearProjectKeys is ClearProject for a process that knows entries the shared
// index may lack.
func (p *ProjectEntries) ClearProjectKeys(ctx context.Context, projectID string, known []string) error {
	if p == nil || projectID == "" {
		return nil
	}
	ctx = redisadapter.With(ctx, redisadapter.CacheInvalidate)
	barred := time.Now().Add(p.barrierTTL)
	if err := p.client.Set(ctx, p.barrierKey(projectID), 1, p.barrierTTL).Err(); err != nil {
		return fmt.Errorf("write project barrier: %w", err)
	}
	// An index that cannot be read names nothing, and the scan finds the entries.
	members := p.client.SMembers(ctx, p.indexKey(projectID)).Val()
	keys := make([]string, 0, len(known)+len(members))
	for _, key := range slices.Concat(known, members) {
		keys = append(keys, p.entryKey(key))
	}
	if err := p.remove(ctx, keys); err != nil {
		return fmt.Errorf("delete project entries: %w", err)
	}
	if err := p.client.Del(ctx, p.indexKey(projectID)).Err(); err != nil {
		return fmt.Errorf("delete project index: %w", err)
	}
	if len(members) > 0 {
		return nil
	}
	return p.scan(ctx, projectID, barred)
}

// scan looks through every key of Redis for the project's entries. A caller with
// little time may not get through a large Redis, so the next clearing of the
// project goes on where this one stopped.
func (p *ProjectEntries) scan(ctx context.Context, projectID string, barred time.Time) error {
	pattern := p.entryKey(projectID + "\x00*")
	cursor := p.resume(projectID)
	for {
		keys, next, err := p.client.Scan(ctx, cursor, pattern, projectClearBatch).Result()
		if err != nil {
			p.stop(projectID, stoppedScan{cursor: cursor, until: barred})
			return fmt.Errorf("scan project entries: %w", err)
		}
		if err := p.remove(ctx, keys); err != nil {
			p.stop(projectID, stoppedScan{cursor: cursor, until: barred})
			return fmt.Errorf("delete scanned project entries: %w", err)
		}
		if cursor = next; cursor == 0 {
			return nil
		}
	}
}

// resume returns where the project's scan starts.
func (p *ProjectEntries) resume(projectID string) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	scan := p.stopped[projectID]
	delete(p.stopped, projectID)
	if !time.Now().Before(scan.until) {
		return 0
	}
	return scan.cursor
}

// stop keeps where the project's scan stopped, for as long as its barrier lives.
func (p *ProjectEntries) stop(projectID string, at stoppedScan) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	maps.DeleteFunc(p.stopped, func(_ string, scan stoppedScan) bool { return !now.Before(scan.until) })
	p.stopped[projectID] = at
}

// remove deletes the entries of keys. A barrier stays: it was written for a
// change of its own, and it refuses the value from before that change.
func (p *ProjectEntries) remove(ctx context.Context, keys []string) error {
	for batch := range slices.Chunk(keys, projectClearDelete) {
		if err := removeEntriesScript.Run(ctx, p.client, batch).Err(); err != nil {
			return err
		}
	}
	return nil
}

func (p *ProjectEntries) entryKey(key string) string {
	return "strait:cache:" + p.namespace + ":" + key
}

func (p *ProjectEntries) indexKey(projectID string) string {
	return "strait:cache:index:" + p.namespace + ":" + projectID
}

// barrierKey is present while entries of the project may have been read before
// its change.
func (p *ProjectEntries) barrierKey(projectID string) string {
	return "strait:cache:barrier:" + p.namespace + "_project:" + projectID
}

// An entry that cannot be read is deleted like any other.
//
//nolint:dupword // Lua control flow naturally closes nested blocks with adjacent end tokens.
var removeEntriesScript = redis.NewScript(`
local removed = 0
for _, key in ipairs(KEYS) do
  local entry = redis.call("GET", key)
  if entry then
    local ok, decoded = pcall(cjson.decode, entry)
    if not (ok and type(decoded) == "table" and decoded["barrier"] == true) then
      removed = removed + redis.call("DEL", key)
    end
  end
end
return removed
`)
