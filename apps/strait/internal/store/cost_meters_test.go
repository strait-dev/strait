package store

import (
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The shard expression and the check constraint of usage_daily name the same count: a shard
// the constraint refuses would fail the write of every connection that owns it.
func TestUsageDailyShardMatchesTheConstraint(t *testing.T) {
	t.Parallel()
	assert.Contains(t, usageDailyShard, "mod(pg_backend_pid(), "+strconv.Itoa(usageDailyShards)+")")

	up, err := os.ReadFile("../../migrations/000058_usage_daily_shards.up.sql")
	require.NoError(t, err)
	assert.Contains(t, string(up), "shard < "+strconv.Itoa(usageDailyShards),
		"the migration bounds the shard at the count the statements use")
}
