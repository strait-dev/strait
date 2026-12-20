package rest

import (
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// asInProduction gives a test client what cmd/strait adds to the real one.
func asInProduction(client *redis.Client) {
	client.AddHook(redisadapter.New(redisadapter.Config{}))
}

// asInProductionUnhurried is asInProduction with deadlines a busy test machine meets. A test that
// counts the round trips of a request uses it: under -race on a loaded runner a call can miss the
// 50ms deadline of production, and the cache then fails open and reads again by design, which
// RUNS-435 tests. REST-160 tests the deadlines themselves.
func asInProductionUnhurried(client *redis.Client) {
	client.AddHook(redisadapter.New(redisadapter.Config{CallTimeout: 10 * time.Second, GuardedCallTimeout: 10 * time.Second}))
}
