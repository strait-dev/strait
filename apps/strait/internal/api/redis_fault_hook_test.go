package api

import (
	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// asInProduction gives a test client what cmd/strait adds to the real one.
func asInProduction(client *redis.Client) {
	client.AddHook(redisadapter.New(redisadapter.Config{}))
}
