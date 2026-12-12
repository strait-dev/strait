package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
)

func TestWorkerPressure(t *testing.T) {
	t.Parallel()

	// watch returns a pressure that reads the given counts, one a call.
	watch := func(reads ...poolWaits) *workerPressure {
		return &workerPressure{threshold: 50 * time.Millisecond, read: func() poolWaits {
			next := reads[0]
			reads = reads[1:]
			return next
		}}
	}

	t.Run("RUNS-411 a pool that is full for an instant and keeps nobody waiting is not under pressure", func(t *testing.T) {
		t.Parallel()
		p := watch(poolWaits{acquires: 1000, waited: time.Second, full: true})
		assert.False(t, p.high())
	})

	t.Run("RUNS-411 only the waits since the last check count", func(t *testing.T) {
		t.Parallel()
		p := watch(
			poolWaits{acquires: 100, waited: 10 * time.Second},
			poolWaits{acquires: 1100, waited: 11 * time.Second},
			poolWaits{acquires: 1200, waited: 17 * time.Second},
		)
		assert.True(t, p.high(), "100 ms each")
		assert.False(t, p.high(), "1 ms each")
		assert.True(t, p.high(), "60 ms each")
	})

	t.Run("RUNS-411 a full pool that gave out no connection is under pressure", func(t *testing.T) {
		t.Parallel()
		p := watch(poolWaits{acquires: 5}, poolWaits{acquires: 5, full: true}, poolWaits{acquires: 5})
		assert.False(t, p.high())
		assert.True(t, p.high())
		assert.False(t, p.high(), "an idle pool")
	})

	t.Run("RUNS-417 a pool that still opens connections is not under pressure", func(t *testing.T) {
		t.Parallel()
		p := watch(
			poolWaits{acquires: 1, waited: time.Second, open: 10, limit: 11},
			poolWaits{acquires: 2, waited: 2 * time.Second, open: 11, limit: 11},
			poolWaits{acquires: 3, waited: 3 * time.Second, open: 11, limit: 11},
		)
		assert.False(t, p.high(), "the pool has room for one more")
		assert.False(t, p.high(), "it opened the last one")
		assert.True(t, p.high(), "the pool is at its size and the wait was for a used one")
	})

	t.Run("RUNS-411 no pool is no pressure", func(t *testing.T) {
		t.Parallel()
		assert.False(t, newWorkerPressure(nil, &config.Config{}).high())
	})
}
