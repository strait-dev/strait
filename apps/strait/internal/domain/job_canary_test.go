package domain

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCanaryBucket(t *testing.T) {
	t.Parallel()

	// A changed value would move running canaries' keys to the other side.
	assert.Equal(t, 3, CanaryBucket("order-42"), "RUNS-221 one key, one bucket")

	below := map[int]int{}
	const keys = 20000
	for i := range keys {
		bucket := CanaryBucket("key-" + strconv.Itoa(i))
		assert.GreaterOrEqual(t, bucket, 0)
		assert.Less(t, bucket, 100)
		for _, pct := range []int{10, 50} {
			if bucket < pct {
				below[pct]++
			}
		}
	}
	assert.InDelta(t, 0.10, float64(below[10])/keys, 0.02)
	assert.InDelta(t, 0.50, float64(below[50])/keys, 0.02)
}
